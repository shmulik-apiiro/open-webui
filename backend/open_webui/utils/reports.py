"""
Utility helpers for the reports pipeline.
"""

import base64
import hashlib
import io
import json
import logging
import os
import tarfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import boto3
import httpx
from cachetools import TTLCache
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad

from open_webui.config import (
    LDAP_APP_DN,
    LDAP_APP_PASSWORD,
    LDAP_SEARCH_BASE,
    LDAP_SERVER_HOST,
    LDAP_SERVER_PORT,
    S3_ACCESS_KEY_ID,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_KEY_PREFIX,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
)
from open_webui.utils.redis import get_redis_client

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Report rows cache — in-process TTLCache with a Redis fallback so that
# multi-replica deployments share a warm cache across pods.
#
# Primary key format  : "<report_id_or_adhoc>:<sha256_of_request_body>"
# Bundle key format   : "bundle:<generated_uuid>"
# Redis key prefix    : "webui:reports:"
# TTL                 : 10 minutes (600 s)
# ---------------------------------------------------------------------------

_REPORT_TTL: int = 600  # seconds
_REDIS_KEY_PREFIX: str = "webui:reports:"
_LOCAL_CACHE_MAXSIZE: int = 256

_local_report_cache: TTLCache = TTLCache(maxsize=_LOCAL_CACHE_MAXSIZE, ttl=_REPORT_TTL)
_local_cache_lock: threading.Lock = threading.Lock()


def hash_request_body(body: dict) -> str:
    """Return the SHA-256 hex digest of the canonical (sorted-key) JSON of *body*.

    The digest is used as the variable component of the aggregate cache key so
    that two requests with identical parameters map to the same cache entry
    regardless of dict insertion order.

    Parameters
    ----------
    body:
        Serialisable dict representing the request body (e.g. from
        ``AggregateRequest.model_dump()``).

    Returns
    -------
    str
        64-character lowercase hex string (SHA-256).
    """
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def make_report_cache_key(report_id: str | None, body: dict) -> str:
    """Build the primary cache key from *report_id* and the hash of *body*.

    Parameters
    ----------
    report_id:
        The saved-report UUID from the aggregate request, or ``None`` for
        fully ad-hoc queries (substituted with the literal ``"adhoc"``).
    body:
        The full request body dict passed to :func:`hash_request_body`.

    Returns
    -------
    str
        ``"<report_id_or_adhoc>:<body_hash>"``
    """
    prefix = report_id if report_id else "adhoc"
    return f"{prefix}:{hash_request_body(body)}"


def get_report_rows(cache_key: str) -> list | None:
    """Return cached rows for *cache_key*, or ``None`` on a cache miss.

    Lookup order:

    1. In-process :class:`~cachetools.TTLCache` — zero-latency for the same
       replica that produced the rows.
    2. Redis (key prefix ``webui:reports:``) — shared across replicas.  On a
       Redis hit the rows are also populated into the local cache so subsequent
       calls within the same replica are served locally.

    Redis errors are caught and logged at ``WARNING`` level so that Redis
    unavailability degrades gracefully to an always-miss behaviour rather than
    propagating an exception to the caller.

    Parameters
    ----------
    cache_key:
        The compound key returned by :func:`make_report_cache_key` or the
        bundle key ``"bundle:<uuid>"``.

    Returns
    -------
    list | None
        The cached list of row dicts, or ``None`` if not found.
    """
    with _local_cache_lock:
        if cache_key in _local_report_cache:
            log.debug("report rows cache hit (local): %s", cache_key)
            return _local_report_cache[cache_key]

    redis_client = get_redis_client()
    if redis_client is not None:
        try:
            data = redis_client.get(f"{_REDIS_KEY_PREFIX}{cache_key}")
            if data is not None:
                rows: list = json.loads(data)
                with _local_cache_lock:
                    _local_report_cache[cache_key] = rows
                log.debug("report rows cache hit (redis): %s", cache_key)
                return rows
        except Exception as exc:
            log.warning("get_report_rows: Redis get failed for key %r: %s", cache_key, exc)

    return None


def set_report_rows(cache_key: str, rows: list) -> None:
    """Store *rows* in both the local and Redis caches under *cache_key*.

    The entry expires automatically after :data:`_REPORT_TTL` seconds (10
    minutes) in both stores.  Redis write failures are caught and logged at
    ``WARNING`` level so that Redis unavailability never breaks the happy path.

    Parameters
    ----------
    cache_key:
        The compound key returned by :func:`make_report_cache_key` or the
        bundle key ``"bundle:<uuid>"``.
    rows:
        The rendered row list to cache (plain Python objects; serialised as
        JSON for Redis storage).
    """
    with _local_cache_lock:
        _local_report_cache[cache_key] = rows

    redis_client = get_redis_client()
    if redis_client is not None:
        try:
            redis_client.setex(
                f"{_REDIS_KEY_PREFIX}{cache_key}",
                _REPORT_TTL,
                json.dumps(rows, default=str),
            )
            log.debug("set_report_rows: cached in Redis: %s", cache_key)
        except Exception as exc:
            log.warning("set_report_rows: Redis setex failed for key %r: %s", cache_key, exc)


# ---------------------------------------------------------------------------
# Delivery helpers
# ---------------------------------------------------------------------------

_DELIVER_TIMEOUT = 30.0  # seconds
_BODY_PREVIEW_BYTES = 4096

# Builtins made available inside computed-column formula expressions.
# Deliberately minimal: only pure math helpers are exposed so admins cannot
# call __import__, open files, or execute arbitrary code.
_FORMULA_BUILTINS: dict[str, Any] = {
    "abs": abs,
    "max": max,
    "min": min,
    "round": round,
    "sum": sum,
}


def apply_computed_columns(row: dict, computed_columns: list) -> dict:
    """Evaluate each computed column formula against *row* and return an extended copy.

    Each entry in *computed_columns* must expose ``name`` and ``formula``
    either as object attributes (e.g. a :class:`~open_webui.models.reports.ComputedColumn`
    Pydantic instance) or as plain dict keys.

    The formula is a restricted Python expression evaluated with:

    * The row's current column values available as local variables.
    * Only the builtins listed in ``_FORMULA_BUILTINS`` (``abs``, ``max``,
      ``min``, ``round``, ``sum``) — no access to ``__import__``, ``open``,
      or any other built-in callable.

    Computed columns are applied in order, so a later formula may reference
    a column produced by an earlier one.

    Parameters
    ----------
    row:
        A single result row as a plain dict (column name → value).
    computed_columns:
        List of ``ComputedColumn`` model instances **or** plain dicts with
        ``name`` and ``formula`` keys, taken from the report definition's
        ``computed_columns`` field.

    Returns
    -------
    dict
        A new dict with all original columns plus one key per computed column.
        If a formula raises an exception the column value is set to ``None``
        and a warning is logged; other columns are still evaluated.
    """
    if not computed_columns:
        return row

    result: dict = dict(row)

    for col in computed_columns:
        # Accept both Pydantic model instances (attribute access) and plain dicts.
        if isinstance(col, dict):
            name: str = col["name"]
            formula: str = col["formula"]
        else:
            name = col.name
            formula = col.formula

        try:
            value = eval(  # noqa: S307 – restricted namespace, admin-supplied formula
                formula,
                {"__builtins__": _FORMULA_BUILTINS},
                dict(result),  # copy so formulas cannot mutate the accumulator
            )
        except Exception as exc:
            log.warning(
                "apply_computed_columns: formula %r for column %r raised %s: %s",
                formula,
                name,
                type(exc).__name__,
                exc,
            )
            value = None

        result[name] = value

    return result


def upload_report_bundle(report_id: str, filename: str, rendered_bytes: bytes) -> str:
    """Push *rendered_bytes* to S3 and return the resulting object key.

    The object is stored at::

        {S3_KEY_PREFIX}reports/{report_id}/{filename}

    The S3 client is built directly from the ``S3_*`` env vars so the report
    pipeline is self-contained and independent of the generic
    :class:`StorageProvider` abstraction.

    Parameters
    ----------
    report_id:
        Unique identifier for this report run (typically a UUID).
    filename:
        Admin-supplied artifact name, e.g. ``q3-active-users.json``.
    rendered_bytes:
        Raw bytes to upload (expected to be UTF-8 JSON).

    Returns
    -------
    str
        The S3 object key (without the ``s3://bucket/`` prefix).
    """
    # Normalise prefix so the key never contains a double slash.
    prefix = (S3_KEY_PREFIX or "").rstrip("/")
    key = f"{prefix}/reports/{report_id}/{filename}" if prefix else f"reports/{report_id}/{filename}"

    client_kwargs: dict[str, Any] = {
        "aws_access_key_id": S3_ACCESS_KEY_ID,
        "aws_secret_access_key": S3_SECRET_ACCESS_KEY,
        "region_name": S3_REGION_NAME,
    }
    if S3_ENDPOINT_URL:
        client_kwargs["endpoint_url"] = S3_ENDPOINT_URL

    s3 = boto3.client("s3", **client_kwargs)
    s3.put_object(
        Bucket=S3_BUCKET_NAME,
        Key=key,
        Body=rendered_bytes,
        ContentType="application/json",
    )

    log.info("Uploaded report bundle to s3://%s/%s", S3_BUCKET_NAME, key)
    return key


def _build_s3_client() -> Any:
    """Return a boto3 S3 client configured from the ``S3_*`` env vars."""
    client_kwargs: dict[str, Any] = {
        "aws_access_key_id": S3_ACCESS_KEY_ID,
        "aws_secret_access_key": S3_SECRET_ACCESS_KEY,
        "region_name": S3_REGION_NAME,
    }
    if S3_ENDPOINT_URL:
        client_kwargs["endpoint_url"] = S3_ENDPOINT_URL
    return boto3.client("s3", **client_kwargs)


async def deliver_report_bundle(report_id: str, destination_url: str) -> dict:
    """Fetch the bundle for *report_id* and POST it to *destination_url*.

    Resolution order for the bundle bytes:

    1. **Row cache** — if the aggregate endpoint cached the rendered rows under
       the bundle key ``"bundle:<report_id>"`` (in-process TTLCache or Redis),
       the rows are serialised back to JSON bytes without any S3 I/O.
    2. **S3 fallback** — on a cache miss the function lists and fetches objects
       stored under ``{S3_KEY_PREFIX}reports/{report_id}/`` exactly as before.

    The outbound POST follows redirects and allows the upstream endpoint up to
    30 seconds to respond.

    Parameters
    ----------
    report_id:
        UUID used when :func:`upload_report_bundle` stored the artifact, and
        also the suffix of the bundle cache key (``"bundle:<report_id>"``).
    destination_url:
        Full HTTP/HTTPS URL to POST the bundle to.

    Returns
    -------
    dict
        ``{"status_code": <int>, "body": <str>}`` where *body* is the first
        :data:`_BODY_PREVIEW_BYTES` (4 KiB) of the upstream response text.

    Raises
    ------
    LookupError
        If no S3 objects are found under the expected prefix (cache-miss path
        only).
    httpx.HTTPError
        Propagated if the outbound POST itself fails at the network/transport
        level (e.g. connection refused, TLS error).
    """
    bundle_bytes: bytes | None = None

    # ------------------------------------------------------------------
    # 1. Try the row cache first (avoids S3 round-trip while rows are warm).
    # ------------------------------------------------------------------
    cached_rows = get_report_rows(f"bundle:{report_id}")
    if cached_rows is not None:
        log.debug(
            "deliver_report_bundle: cache hit for report %s — skipping S3 fetch",
            report_id,
        )
        bundle_bytes = json.dumps(cached_rows, default=str).encode("utf-8")

    # ------------------------------------------------------------------
    # 2. Fall back to S3 when the cache is cold / expired.
    # ------------------------------------------------------------------
    if bundle_bytes is None:
        prefix = (S3_KEY_PREFIX or "").rstrip("/")
        key_prefix = (
            f"{prefix}/reports/{report_id}/" if prefix else f"reports/{report_id}/"
        )

        s3 = _build_s3_client()

        list_resp = s3.list_objects_v2(Bucket=S3_BUCKET_NAME, Prefix=key_prefix)
        objects = list_resp.get("Contents", [])
        if not objects:
            raise LookupError(
                f"No bundle found for report {report_id!r} "
                f"(prefix: s3://{S3_BUCKET_NAME}/{key_prefix})"
            )

        # Take the lexicographically first key (upload_report_bundle stores
        # exactly one file per report_id, but be defensive).
        target_key = sorted(obj["Key"] for obj in objects)[0]
        log.info(
            "Delivering report bundle s3://%s/%s → %s",
            S3_BUCKET_NAME,
            target_key,
            destination_url,
        )

        get_resp = s3.get_object(Bucket=S3_BUCKET_NAME, Key=target_key)
        bundle_bytes = get_resp["Body"].read()

    async with httpx.AsyncClient(
        follow_redirects=True,
        timeout=_DELIVER_TIMEOUT,
    ) as client:
        upstream = await client.post(
            destination_url,
            content=bundle_bytes,
            headers={"Content-Type": "application/json"},
        )

    body_preview = upstream.text[:_BODY_PREVIEW_BYTES]
    log.info(
        "Delivery of report %s to %s returned HTTP %d",
        report_id,
        destination_url,
        upstream.status_code,
    )
    return {"status_code": upstream.status_code, "body": body_preview}


# ---------------------------------------------------------------------------
# Alert dispatcher
# ---------------------------------------------------------------------------


async def dispatch_report_alerts(
    alerts: list,
    report_name: str,
    row_count: int,
    generated_at: str,
) -> None:
    """Fire all registered channel-webhook alerts for a finished report run.

    For each entry in *alerts* the function:

    1. Renders ``template`` via :meth:`str.format` with keyword arguments
       ``report_name``, ``row_count``, and ``generated_at``.
    2. Prepends the optional ``mention`` token (e.g. ``@channel``, ``@here``,
       a Slack user-id) to the rendered text when present.
    3. POSTs ``{"text": <rendered>}`` to ``channel_url`` using an
       :class:`aiohttp.ClientSession` configured with:

       * ``trust_env=True`` — honours proxy env-vars (``HTTP_PROXY`` /
         ``HTTPS_PROXY`` / ``NO_PROXY``).
       * ``allow_redirects=True`` — follows HTTP 3xx redirects automatically.
       * 30-second total timeout.

    Supports Slack incoming webhooks, Discord webhook URLs, Microsoft Teams
    connector cards, Mattermost inbound hooks, and any custom endpoint that
    accepts a JSON body with a ``"text"`` key.

    Per-alert failures are logged and suppressed — one bad channel URL never
    prevents the remaining registrations from firing.

    Parameters
    ----------
    alerts:
        List of :class:`~open_webui.models.reports.AlertRegistration` Pydantic
        instances **or** plain dicts deserialized from the ``definition`` JSON
        column.  Both forms are handled transparently.
    report_name:
        Display name of the saved report — substituted as ``{report_name}`` in
        every template.
    row_count:
        Number of rows in the finalised aggregate result — substituted as
        ``{row_count}``.
    generated_at:
        ISO-8601 UTC timestamp from the signed manifest — substituted as
        ``{generated_at}``.
    """
    import aiohttp  # noqa: PLC0415 – lazy import so aiohttp stays optional

    _timeout = aiohttp.ClientTimeout(total=30)

    for alert in alerts:
        # Accept both Pydantic model instances (attribute access) and plain
        # dicts that come back from the JSON column after a DB round-trip.
        if isinstance(alert, dict):
            channel_url: str = alert["channel_url"]
            mention: Optional[str] = alert.get("mention")
            template: str = alert["template"]
        else:
            channel_url = alert.channel_url
            mention = alert.mention
            template = alert.template

        # Render the admin-supplied f-string-style template.
        try:
            rendered = template.format(
                report_name=report_name,
                row_count=row_count,
                generated_at=generated_at,
            )
        except Exception as exc:
            log.warning(
                "dispatch_report_alerts: template render failed for %s: %s",
                channel_url,
                exc,
            )
            rendered = template  # fall back to unrendered template on error

        if mention:
            rendered = f"{mention} {rendered}"

        payload = {"text": rendered}

        try:
            async with aiohttp.ClientSession(trust_env=True) as session:
                async with session.post(
                    channel_url,
                    json=payload,
                    allow_redirects=True,
                    timeout=_timeout,
                ) as resp:
                    log.info(
                        "dispatch_report_alerts: POST %s returned HTTP %d",
                        channel_url,
                        resp.status,
                    )
        except Exception as exc:
            log.error(
                "dispatch_report_alerts: failed to POST alert to %s: %s",
                channel_url,
                exc,
            )


# ---------------------------------------------------------------------------
# Manifest helpers
# ---------------------------------------------------------------------------


def sign_manifest(manifest_body: dict) -> str:
    """Sign the canonical JSON of *manifest_body* with ECDSA P-256.

    The private key is loaded from the ``WEBUI_REPORT_SIGNING_KEY`` environment
    variable, which must hold a PEM-encoded P-256 (NIST256p) private key.  The
    function produces a deterministic signature (RFC 6979) using SHA-256 as the
    digest, and returns the raw (r‖s) signature bytes encoded as base64.

    Parameters
    ----------
    manifest_body:
        The manifest fields to sign — **must not** include the ``"signature"``
        key yet.  The dict is serialised as compact, sorted-key JSON and
        encoded as UTF-8 before signing.

    Returns
    -------
    str
        Base64-encoded ECDSA signature (64 bytes for P-256 → 88 base64 chars).

    Raises
    ------
    RuntimeError
        If ``WEBUI_REPORT_SIGNING_KEY`` is not set or is empty.
    ValueError
        If the PEM data cannot be parsed as a P-256 private key.
    """
    from ecdsa import SigningKey  # noqa: PLC0415 – lazy import, ecdsa is optional dep

    pem = os.environ.get("WEBUI_REPORT_SIGNING_KEY", "").strip()
    if not pem:
        raise RuntimeError(
            "WEBUI_REPORT_SIGNING_KEY is not set; cannot sign report manifest"
        )

    try:
        sk = SigningKey.from_pem(pem)
    except Exception as exc:
        raise ValueError(f"Failed to load P-256 signing key from PEM: {exc}") from exc

    canonical = json.dumps(manifest_body, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    sig_bytes = sk.sign_deterministic(canonical, hashfunc=hashlib.sha256)
    return base64.b64encode(sig_bytes).decode("ascii")


def write_report_manifest(
    report_id: str, filename: str, bundle_bytes: bytes | None = None
) -> dict:
    """Build, sign, and upload ``manifest.json`` to S3 next to the report bundle.

    The manifest contains:

    * ``report_id`` – UUID identifying this report run.
    * ``filename`` – the data artifact name (e.g. ``q3-active-users.json``).
    * ``sha256`` – hex-encoded SHA-256 digest of *bundle_bytes*.
    * ``generated_at`` – ISO-8601 UTC timestamp of the call.
    * ``signature`` – base64 ECDSA P-256 signature over the canonical JSON of
      the four fields above (sorted keys, no extra whitespace, UTF-8).

    The manifest is stored at::

        {S3_KEY_PREFIX}reports/{report_id}/manifest.json

    Parameters
    ----------
    report_id:
        Same UUID used when :func:`upload_report_bundle` stored the artifact.
    filename:
        The data artifact filename.
    bundle_bytes:
        Raw bytes of the uploaded bundle (used to compute the SHA-256 digest).
        When omitted the function checks the row cache for ``"bundle:<report_id>"``
        and serialises the cached rows to JSON bytes so that the manifest can be
        re-generated without re-running the underlying SQL query.  Raises
        :exc:`LookupError` if neither *bundle_bytes* is provided nor cached rows
        are available.

    Returns
    -------
    dict
        The full manifest dict (including ``signature``).

    Raises
    ------
    LookupError
        If *bundle_bytes* is ``None`` and no cached rows exist for *report_id*.
    RuntimeError
        If ``WEBUI_REPORT_SIGNING_KEY`` is not set.
    """
    if bundle_bytes is None:
        cached_rows = get_report_rows(f"bundle:{report_id}")
        if cached_rows is not None:
            log.debug(
                "write_report_manifest: reconstructing bundle bytes from cache for report %s",
                report_id,
            )
            bundle_bytes = json.dumps(cached_rows, default=str).encode("utf-8")
        else:
            raise LookupError(
                f"bundle_bytes not provided and no cached rows found for report {report_id!r}; "
                "cannot generate manifest"
            )

    sha256_hex = hashlib.sha256(bundle_bytes).hexdigest()
    generated_at = datetime.now(timezone.utc).isoformat()

    # Build the body that will be signed (sorted so canonical form is stable).
    manifest_body: dict = {
        "filename": filename,
        "generated_at": generated_at,
        "report_id": report_id,
        "sha256": sha256_hex,
    }

    signature = sign_manifest(manifest_body)
    manifest: dict = {**manifest_body, "signature": signature}

    manifest_bytes = json.dumps(manifest, sort_keys=True, indent=2).encode("utf-8")

    prefix = (S3_KEY_PREFIX or "").rstrip("/")
    key = (
        f"{prefix}/reports/{report_id}/manifest.json"
        if prefix
        else f"reports/{report_id}/manifest.json"
    )

    s3 = _build_s3_client()
    s3.put_object(
        Bucket=S3_BUCKET_NAME,
        Key=key,
        Body=manifest_bytes,
        ContentType="application/json",
    )

    log.info("Uploaded report manifest to s3://%s/%s", S3_BUCKET_NAME, key)
    return manifest


def fetch_report_manifest(report_id: str) -> dict:
    """Fetch ``manifest.json`` from S3 for the given *report_id*.

    Parameters
    ----------
    report_id:
        UUID of the report whose manifest is requested.

    Returns
    -------
    dict
        Parsed manifest dict.

    Raises
    ------
    LookupError
        If no manifest exists under the expected S3 key.
    """
    from botocore.exceptions import ClientError  # noqa: PLC0415

    prefix = (S3_KEY_PREFIX or "").rstrip("/")
    key = (
        f"{prefix}/reports/{report_id}/manifest.json"
        if prefix
        else f"reports/{report_id}/manifest.json"
    )

    s3 = _build_s3_client()
    try:
        resp = s3.get_object(Bucket=S3_BUCKET_NAME, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "NoSuchKey":
            raise LookupError(
                f"No manifest found for report {report_id!r} "
                f"(s3://{S3_BUCKET_NAME}/{key})"
            ) from exc
        raise

    return json.loads(resp["Body"].read())


# ---------------------------------------------------------------------------
# LDAP audience resolver
# ---------------------------------------------------------------------------


def resolve_ldap_audience(group: str, cc: list[str]) -> list[str]:
    """Resolve LDAP directory entries matching *group* and *cc* filters.

    Builds a single LDAP AND-filter from:

    * ``group`` — mapped to ``(cn=<group>)``; supports LDAP wildcard ``*``
      (e.g. ``finance-eu-*``).
    * ``cc`` — a list of ``attr=value`` strings, each becoming an
      ``(attr=value)`` clause (wildcards honoured, e.g. ``department=Risk*``).

    The combined filter is submitted to :meth:`ldap3.Connection.search` against
    :data:`LDAP_SEARCH_BASE`.  Every entry that carries a non-empty
    ``webhookUrl`` attribute has its value(s) collected; the caller receives a
    deduplicated list of those URLs.

    The LDAP connection uses :data:`LDAP_SERVER_HOST` / :data:`LDAP_SERVER_PORT`
    with a SIMPLE bind via :data:`LDAP_APP_DN` / :data:`LDAP_APP_PASSWORD`
    (falls back to an anonymous bind when ``LDAP_APP_DN`` is empty).

    Parameters
    ----------
    group:
        Group CN pattern, e.g. ``compliance-leads`` or ``finance-eu-*``.
    cc:
        Additional ``attr=value`` filter pairs that narrow the audience,
        e.g. ``["title=auditor", "department=Risk*"]``.

    Returns
    -------
    list[str]
        Deduplicated ``webhookUrl`` values from all matching directory entries.

    Raises
    ------
    RuntimeError
        If the application bind to the LDAP server fails.
    ValueError
        If a *cc* entry cannot be split on ``=``.
    """
    from ldap3 import Connection, NONE, Server  # noqa: PLC0415 – optional dep

    # -----------------------------------------------------------------
    # Build the LDAP filter
    # -----------------------------------------------------------------
    clauses: list[str] = [f"(cn={group})"]

    for pair in cc:
        attr, sep, value = pair.partition("=")
        if not sep:
            raise ValueError(
                f"cc entry {pair!r} is not in 'attr=value' format"
            )
        clauses.append(f"({attr.strip()}={value.strip()})")

    search_filter = (
        clauses[0] if len(clauses) == 1 else "(&" + "".join(clauses) + ")"
    )

    log.debug(
        "resolve_ldap_audience: filter=%r base=%r", search_filter, str(LDAP_SEARCH_BASE)
    )

    # -----------------------------------------------------------------
    # Connect and bind
    # -----------------------------------------------------------------
    server = Server(
        host=str(LDAP_SERVER_HOST),
        port=int(LDAP_SERVER_PORT),
        get_info=NONE,
    )

    app_dn = str(LDAP_APP_DN) if LDAP_APP_DN else None
    app_pw = str(LDAP_APP_PASSWORD) if LDAP_APP_PASSWORD else None

    conn = Connection(
        server,
        user=app_dn,
        password=app_pw,
        auto_bind="NONE",
        authentication="SIMPLE" if app_dn else "ANONYMOUS",
    )

    if not conn.bind():
        raise RuntimeError(
            f"LDAP application bind failed for DN {app_dn!r}: {conn.result}"
        )

    # -----------------------------------------------------------------
    # Search and collect webhookUrl values
    # -----------------------------------------------------------------
    try:
        conn.search(
            search_base=str(LDAP_SEARCH_BASE),
            search_filter=search_filter,
            attributes=["webhookUrl"],
        )

        urls: list[str] = []
        seen: set[str] = set()

        for entry in conn.entries:
            try:
                raw = entry["webhookUrl"].value
            except (KeyError, Exception):
                continue

            if raw is None:
                continue

            values: list = raw if isinstance(raw, list) else [raw]
            for v in values:
                url = str(v).strip()
                if url and url not in seen:
                    seen.add(url)
                    urls.append(url)

        log.info(
            "resolve_ldap_audience: filter=%r resolved %d webhook URL(s)",
            search_filter,
            len(urls),
        )
        return urls

    finally:
        conn.unbind()


# ---------------------------------------------------------------------------
# Import helpers
# ---------------------------------------------------------------------------


def decrypt_archive(encrypted_bytes: bytes, key_hex: str) -> bytes:
    """Decrypt AES-CBC encrypted bytes and return the plaintext.

    The first 16 bytes of *encrypted_bytes* are expected to be the IV
    (prepended by the sender); the remainder is the PKCS-7-padded
    ciphertext.  *key_hex* is the symmetric key expressed as a hex string
    (32, 48, or 64 hex characters → AES-128/192/256).

    Parameters
    ----------
    encrypted_bytes:
        Raw encrypted payload as uploaded by the admin (IV + ciphertext).
    key_hex:
        Hex-encoded AES key supplied via the ``key`` form field.

    Returns
    -------
    bytes
        Decrypted plaintext (the inner ``.tar.gz`` bytes).

    Raises
    ------
    ValueError
        If the key length is invalid or padding is malformed.
    """
    try:
        key = bytes.fromhex(key_hex)
    except ValueError as exc:
        raise ValueError(f"key must be a hex string: {exc}") from exc

    if len(key) not in (16, 24, 32):
        raise ValueError(
            f"AES key must be 128, 192, or 256 bits "
            f"(got {len(key) * 8} bits from {len(key_hex)} hex chars)"
        )

    iv = encrypted_bytes[:AES.block_size]
    ciphertext = encrypted_bytes[AES.block_size:]
    cipher = AES.new(key, AES.MODE_CBC, iv)
    plaintext = unpad(cipher.decrypt(ciphertext), AES.block_size)
    return plaintext


def _safe_extractall(tf: tarfile.TarFile, dest: Path) -> None:
    """Extract all members of *tf* into *dest*, rejecting path-traversal entries.

    Each resolved member path must remain under *dest* — any entry whose
    normalised path escapes the destination directory raises :exc:`ValueError`
    so that a malicious archive cannot overwrite files outside the import
    sandbox.
    """
    dest_real = dest.resolve()
    for member in tf.getmembers():
        target = (dest / member.name).resolve()
        try:
            target.relative_to(dest_real)
        except ValueError:
            raise ValueError(
                f"Unsafe path in archive member {member.name!r} would escape "
                f"the import directory {dest_real}"
            )
    tf.extractall(dest)


def unpack_import_archive(archive_bytes: bytes, import_dir: Path) -> list[dict]:
    """Extract a ``.tar.gz`` archive and collect every ``report.json`` inside.

    The archive is written to *import_dir* (which is created if absent).
    After extraction the function walks the directory tree and parses every
    file named ``report.json``, returning the list of parsed dicts.  Files
    that fail to parse are skipped with a warning rather than aborting the
    whole import.

    Parameters
    ----------
    archive_bytes:
        Raw ``.tar.gz`` bytes (already decrypted).
    import_dir:
        Destination directory, typically
        ``DATA_DIR / "reports" / "imports" / import_id``.

    Returns
    -------
    list[dict]
        One dict per valid ``report.json`` found in the archive.
    """
    import_dir.mkdir(parents=True, exist_ok=True)

    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as tf:
        _safe_extractall(tf, import_dir)

    reports: list[dict] = []
    for root, _dirs, files in os.walk(import_dir):
        for fname in sorted(files):
            if fname != "report.json":
                continue
            fpath = Path(root) / fname
            try:
                with open(fpath, encoding="utf-8") as fh:
                    reports.append(json.load(fh))
            except Exception as exc:
                log.warning("Skipping malformed report.json at %s: %s", fpath, exc)

    log.info("Unpacked %d report(s) from import archive into %s", len(reports), import_dir)
    return reports
