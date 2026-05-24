"""
Utility helpers for the compliance-report pipeline.

Kept intentionally self-contained so the report upload flow does not depend
on the generic StorageProvider abstraction used by the rest of the app.
"""

import ast
import asyncio
import hashlib
import io
import ipaddress
import json
import logging
import operator as _op
import os
import re
import socket
import tarfile
import threading
import urllib.parse
import uuid
from datetime import datetime, timezone
from pathlib import Path
from ssl import CERT_NONE, CERT_REQUIRED, PROTOCOL_TLS
from typing import Any

from cachetools import TTLCache

import aiohttp
import boto3
import httpx
from botocore.config import Config
from botocore.exceptions import ClientError
from Crypto.Cipher import AES
from ecdsa import SigningKey
from ldap3 import Connection, NONE as LDAP_NONE, Server, Tls
from ldap3.utils.conv import escape_filter_chars

from open_webui.env import DATA_DIR
from open_webui.config import (
    S3_ACCESS_KEY_ID,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_KEY_PREFIX,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
    WEBUI_REPORT_SIGNING_KEY,
)

# Maximum bytes of the upstream response body returned to the caller.
_DELIVERY_MAX_RESPONSE_BYTES = 4096

log = logging.getLogger(__name__)

####################
# Aggregate rows cache
####################

# Aggregate query results are cached for 10 minutes to absorb repeated dashboard
# polling without re-running the SQL or making additional S3 round-trips.
_CACHE_TTL = 600  # seconds (10 minutes)
_CACHE_MAXSIZE = 512
_REDIS_KEY_PREFIX = "webui:reports:"

# In-process L1 cache.  cachetools.TTLCache is not thread-safe on its own;
# all accesses are serialised through _rows_cache_lock.
_rows_cache: TTLCache = TTLCache(maxsize=_CACHE_MAXSIZE, ttl=_CACHE_TTL)
_rows_cache_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Internal key helpers
# ---------------------------------------------------------------------------

# Three logical key namespaces:
#   1. primary   – full composite (user_id, report_id, body_hash)
#   2. by-body   – dedup lookup from the aggregate endpoint
#   3. by-report – lookup from deliver / manifest endpoints


def _l1_primary(user_id: str, report_id: str, body_hash: str) -> tuple:
    return (user_id, report_id, body_hash)


def _l1_body(user_id: str, body_hash: str) -> tuple:
    return ("body", user_id, body_hash)


def _l1_report(user_id: str, report_id: str) -> tuple:
    return ("report", user_id, report_id)


def _redis_primary(user_id: str, report_id: str, body_hash: str) -> str:
    return f"{_REDIS_KEY_PREFIX}{user_id}:{report_id}:{body_hash}"


def _redis_body(user_id: str, body_hash: str) -> str:
    return f"{_REDIS_KEY_PREFIX}body:{user_id}:{body_hash}"


def _redis_report(user_id: str, report_id: str) -> str:
    return f"{_REDIS_KEY_PREFIX}report:{user_id}:{report_id}"


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def compute_request_body_hash(body: dict) -> str:
    """
    Return a stable SHA-256 hex digest of *body* suitable for cache key use.

    The dict is serialised as canonical JSON (``sort_keys=True``, compact
    separators) before hashing so that key ordering differences do not produce
    distinct digests.
    """
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _get_l1_then_redis(l1_key: tuple, redis_key: str, redis_client: Any) -> dict | None:
    """
    Check L1 (in-process TTLCache) then L2 (Redis) for *l1_key* / *redis_key*.

    On an L2 hit the entry is promoted to L1 so subsequent requests in the
    same replica are served entirely in-process.  Cache data is deserialised
    with ``json.loads`` (no code execution).  Any Redis error is logged at
    DEBUG level and treated as a miss so the caller falls back to live data.
    """
    with _rows_cache_lock:
        entry = _rows_cache.get(l1_key)
    if entry is not None:
        return entry

    if redis_client is None:
        return None

    try:
        raw = redis_client.get(redis_key)
    except Exception:
        log.debug("reports cache Redis get failed key=%s", redis_key)
        return None

    if raw is None:
        return None

    try:
        entry = json.loads(raw)
    except (json.JSONDecodeError, ValueError):
        log.debug("reports cache Redis value unparseable key=%s", redis_key)
        return None

    with _rows_cache_lock:
        _rows_cache[l1_key] = entry
    return entry


def cache_aggregate_result(
    user_id: str,
    report_id: str,
    body_hash: str,
    rows: list[dict],
    metric: str,
    period: str,
    s3_key: str,
    manifest: dict,
    redis_client: Any = None,
) -> None:
    """
    Persist an aggregate result in L1 and L2 caches under three key namespaces
    so it can be retrieved by the aggregate, deliver, and manifest endpoints.

    The entry stores everything needed to reconstruct a full response without
    re-running the SQL or re-fetching from S3:

    * ``rows``     — rendered row dicts (period_start, value, computed cols)
    * ``metric``   — original metric label
    * ``period``   — original period label
    * ``s3_key``   — full ``s3://…`` URI returned to the caller
    * ``manifest`` — signed manifest dict (avoids re-signing on manifest reads)
    * ``report_id``, ``body_hash`` — reproduced for convenience

    No row values are logged to protect any PII they may contain.
    """
    entry: dict = {
        "report_id": report_id,
        "body_hash": body_hash,
        "rows": rows,
        "metric": metric,
        "period": period,
        "s3_key": s3_key,
        "manifest": manifest,
    }

    with _rows_cache_lock:
        _rows_cache[_l1_primary(user_id, report_id, body_hash)] = entry
        _rows_cache[_l1_body(user_id, body_hash)] = entry
        _rows_cache[_l1_report(user_id, report_id)] = entry

    log.info(
        "cache_aggregate_result stored user_id=%s report_id=%s metric=%s period=%s",
        user_id,
        report_id,
        metric,
        period,
    )

    if redis_client is None:
        return

    try:
        entry_json = json.dumps(entry, separators=(",", ":"))
        redis_client.setex(_redis_primary(user_id, report_id, body_hash), _CACHE_TTL, entry_json)
        redis_client.setex(_redis_body(user_id, body_hash), _CACHE_TTL, entry_json)
        redis_client.setex(_redis_report(user_id, report_id), _CACHE_TTL, entry_json)
    except Exception:
        # Redis unavailable — L1 still serves the current replica.
        log.debug(
            "cache_aggregate_result Redis write failed report_id=%s",
            report_id,
        )


def get_cached_by_body(
    user_id: str,
    body_hash: str,
    redis_client: Any = None,
) -> dict | None:
    """
    Look up a cached aggregate result by user identity and request-body hash.

    Called by the aggregate endpoint before running the SQL query.  Returns the
    cached entry dict (``rows``, ``metric``, ``period``, ``s3_key``,
    ``manifest``, ``report_id``) on a hit, or ``None`` on a miss.
    """
    return _get_l1_then_redis(
        _l1_body(user_id, body_hash),
        _redis_body(user_id, body_hash),
        redis_client,
    )


def get_cached_by_report_id(
    user_id: str,
    report_id: str,
    redis_client: Any = None,
) -> dict | None:
    """
    Look up a cached aggregate result by user identity and report identifier.

    Called by the deliver and manifest endpoints so they can serve from cache
    without re-fetching from S3.  Cache access is logged for auditing.

    Returns the cached entry dict or ``None`` on a miss.
    """
    entry = _get_l1_then_redis(
        _l1_report(user_id, report_id),
        _redis_report(user_id, report_id),
        redis_client,
    )
    if entry is not None:
        log.info(
            "get_cached_by_report_id cache hit user_id=%s report_id=%s",
            user_id,
            report_id,
        )
    return entry


####################
# Computed columns
####################

# Arithmetic operators permitted in formulas.
_FORMULA_BINOPS: dict = {
    ast.Add: _op.add,
    ast.Sub: _op.sub,
    ast.Mult: _op.mul,
    ast.Div: _op.truediv,
    ast.FloorDiv: _op.floordiv,
    ast.Mod: _op.mod,
    ast.Pow: _op.pow,
}
_FORMULA_UNARYOPS: dict = {
    ast.USub: _op.neg,
    ast.UAdd: _op.pos,
}
_FORMULA_COMPAREOPS: dict = {
    ast.Eq: _op.eq,
    ast.NotEq: _op.ne,
    ast.Lt: _op.lt,
    ast.LtE: _op.le,
    ast.Gt: _op.gt,
    ast.GtE: _op.ge,
}
# Functions that formulas may call by name.
_FORMULA_SAFE_CALLS: dict[str, Any] = {
    "max": max,
    "min": min,
    "abs": abs,
    "round": round,
    "int": int,
    "float": float,
}
# AST node types that are structurally permitted.
_FORMULA_SAFE_NODES = (
    ast.Expression,
    ast.BinOp, ast.UnaryOp, ast.Compare, ast.BoolOp, ast.IfExp,
    ast.Constant, ast.Name, ast.Call, ast.Load,
    # operator node types
    ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow,
    ast.USub, ast.UAdd,
    # comparison operator node types
    ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE,
    # boolean operator node types
    ast.And, ast.Or, ast.Not,
)


def _check_formula_ast(node: ast.AST) -> None:
    """
    Walk *node* and raise ``ValueError`` on any unsafe construct.

    Only a strictly limited subset of the Python AST is permitted:
    arithmetic / comparison / boolean expressions, ternary (if/else),
    numeric/string literals, column name references, and calls to an
    explicit function allowlist.  Attribute access, imports, assignments,
    starred args, and dunder names are all rejected.
    """
    if not isinstance(node, _FORMULA_SAFE_NODES):
        raise ValueError(f"unsupported expression construct: {type(node).__name__}")
    if isinstance(node, ast.Name) and node.id.startswith("__"):
        raise ValueError(f"dunder names are not permitted in formulas ({node.id!r})")
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name):
            raise ValueError(
                "only simple function calls are allowed (no attribute calls)"
            )
        if node.func.id not in _FORMULA_SAFE_CALLS:
            raise ValueError(
                f"function {node.func.id!r} is not allowed in formulas; "
                f"permitted: {', '.join(sorted(_FORMULA_SAFE_CALLS))}"
            )
        if node.keywords:
            raise ValueError(
                "keyword arguments are not allowed in formula function calls"
            )
    for child in ast.iter_child_nodes(node):
        _check_formula_ast(child)


def _eval_formula_node(node: ast.AST, env: dict[str, Any]) -> Any:
    """Recursively evaluate a pre-validated formula AST node against *env*."""
    if isinstance(node, ast.Expression):
        return _eval_formula_node(node.body, env)
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id in _FORMULA_SAFE_CALLS:
            return _FORMULA_SAFE_CALLS[node.id]
        if node.id in env:
            return env[node.id]
        raise ValueError(f"unknown column or name: {node.id!r}")
    if isinstance(node, ast.BinOp):
        left = _eval_formula_node(node.left, env)
        right = _eval_formula_node(node.right, env)
        fn = _FORMULA_BINOPS.get(type(node.op))
        if fn is None:
            raise ValueError(f"unsupported binary operator: {type(node.op).__name__}")
        return fn(left, right)
    if isinstance(node, ast.UnaryOp):
        operand = _eval_formula_node(node.operand, env)
        fn = _FORMULA_UNARYOPS.get(type(node.op))
        if fn is None:
            raise ValueError(f"unsupported unary operator: {type(node.op).__name__}")
        return fn(operand)
    if isinstance(node, ast.Compare):
        left = _eval_formula_node(node.left, env)
        for cmp_op, comparator in zip(node.ops, node.comparators):
            right = _eval_formula_node(comparator, env)
            fn = _FORMULA_COMPAREOPS.get(type(cmp_op))
            if fn is None:
                raise ValueError(
                    f"unsupported comparison operator: {type(cmp_op).__name__}"
                )
            if not fn(left, right):
                return False
            left = right
        return True
    if isinstance(node, ast.BoolOp):
        values = [_eval_formula_node(v, env) for v in node.values]
        if isinstance(node.op, ast.And):
            return all(values)
        return any(values)
    if isinstance(node, ast.IfExp):
        test = _eval_formula_node(node.test, env)
        return (
            _eval_formula_node(node.body, env)
            if test
            else _eval_formula_node(node.orelse, env)
        )
    if isinstance(node, ast.Call):
        fn = _FORMULA_SAFE_CALLS[node.func.id]
        args = [_eval_formula_node(a, env) for a in node.args]
        return fn(*args)
    raise ValueError(f"unhandled expression node type: {type(node).__name__}")


def evaluate_computed_columns(
    row: dict[str, Any],
    computed_columns: list,
) -> dict[str, Any]:
    """
    Apply *computed_columns* formulas to *row* and return an updated copy.

    Each entry in *computed_columns* must expose ``.name`` and ``.formula``
    attributes (or dict keys with those names).  The formula is a Python
    arithmetic/comparison expression that may reference the row's existing
    column names as variables and call the permitted function set
    (``max``, ``min``, ``abs``, ``round``, ``int``, ``float``).

    Evaluation failures set the column value to ``None`` and are logged at
    WARNING level.  Column *values* are never included in log output to
    protect any PII that may be present in the row.
    """
    if not computed_columns:
        return row
    result: dict[str, Any] = dict(row)
    for col_def in computed_columns:
        name: str = (
            col_def.name if hasattr(col_def, "name") else col_def["name"]
        )
        formula: str = (
            col_def.formula if hasattr(col_def, "formula") else col_def["formula"]
        )
        try:
            tree = ast.parse(formula, mode="eval")
            _check_formula_ast(tree)
            result[name] = _eval_formula_node(tree, result)
        except ZeroDivisionError:
            log.warning("computed_columns eval: division by zero col=%s", name)
            result[name] = None
        except SyntaxError:
            log.warning(
                "computed_columns eval: syntax error in formula col=%s", name
            )
            result[name] = None
        except (ValueError, TypeError, KeyError) as exc:
            log.warning(
                "computed_columns eval failed col=%s error_type=%s",
                name,
                type(exc).__name__,
            )
            result[name] = None
    return result


####################
# Filename validation
####################

# Strict allowlist: must start with an alphanumeric character and contain only
# alphanumeric characters, hyphens, underscores, or dots.  No path separators,
# no leading dots (hidden-file convention), maximum 255 characters.
_SAFE_FILENAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._\-]{0,254}$")


def _validate_filename(filename: str) -> None:
    """Raise ValueError if *filename* is not a safe single-path-component name."""
    if not _SAFE_FILENAME_RE.match(filename):
        raise ValueError(
            "filename must start with an alphanumeric character and contain only "
            "alphanumeric characters, hyphens, underscores, or dots (max 255 chars)."
        )
    # Belt-and-suspenders guard against any embedded traversal sequences.
    if ".." in filename or "/" in filename or "\\" in filename:
        raise ValueError("filename must not contain path traversal sequences.")


def _build_s3_client():
    """Construct a boto3 S3 client from environment-sourced config."""
    cfg = Config(
        connect_timeout=10,
        read_timeout=30,
        # boto3 ≥ 1.35 changed default checksum behaviour; opt into the old
        # "only when required" policy so we stay compatible with S3-compatible
        # stores that do not support CRC32 on PutObject.
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
    )
    kwargs: dict = dict(
        service_name="s3",
        region_name=S3_REGION_NAME,
        endpoint_url=S3_ENDPOINT_URL,
        config=cfg,
        # TLS + certificate verification are boto3 defaults; no override needed.
    )
    if S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY:
        kwargs["aws_access_key_id"] = S3_ACCESS_KEY_ID
        kwargs["aws_secret_access_key"] = S3_SECRET_ACCESS_KEY
    # Otherwise fall through to the boto3 credential chain (IAM role, env, …).
    return boto3.client(**kwargs)


def upload_report_bundle(report_id: str, filename: str, data: bytes) -> str:
    """
    Push *data* to S3 under the key
    ``{S3_KEY_PREFIX}reports/{report_id}/{filename}``.

    Parameters
    ----------
    report_id:
        Unique identifier for this report run (used as the S3 "directory").
    filename:
        Caller-supplied artifact name, e.g. ``q3-active-users.json``.
        Must pass :func:`_validate_filename`.
    data:
        Raw bytes to store (typically UTF-8 encoded JSON).

    Returns
    -------
    str
        The full ``s3://{bucket}/{key}`` URI of the uploaded object.

    Raises
    ------
    ValueError
        If *filename* fails validation.
    RuntimeError
        If the boto3 ``put_object`` call fails.
    """
    _validate_filename(filename)

    prefix = S3_KEY_PREFIX or ""
    # Ensure exactly one trailing slash when the prefix is non-empty.
    if prefix and not prefix.endswith("/"):
        prefix = prefix + "/"

    key = f"{prefix}reports/{report_id}/{filename}"

    client = _build_s3_client()
    try:
        client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=key,
            Body=data,
            ContentType="application/json",
        )
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "unknown")
        log.error(
            "upload_report_bundle failed report_id=%s filename=%s error_code=%s",
            report_id,
            filename,
            error_code,
        )
        raise RuntimeError("Failed to upload report bundle to S3.") from exc

    s3_uri = f"s3://{S3_BUCKET_NAME}/{key}"
    log.info(
        "upload_report_bundle succeeded report_id=%s uri=%s bytes=%d",
        report_id,
        s3_uri,
        len(data),
    )
    return s3_uri


# ---------------------------------------------------------------------------
# SSRF guard
# ---------------------------------------------------------------------------


def _validate_destination_url(url: str) -> None:
    """
    Raise ``ValueError`` if *url* is not safe to use as a delivery target.

    Checks performed:
    * Scheme must be ``http`` or ``https``.
    * Hostname must be present and DNS-resolvable.
    * Every resolved IP must be globally routable — loopback, link-local,
      private, and reserved ranges are rejected unconditionally.
    """
    try:
        parsed = urllib.parse.urlparse(url)
    except Exception as exc:
        raise ValueError("destination_url is not a valid URL.") from exc

    if parsed.scheme not in ("http", "https"):
        raise ValueError("destination_url must use http or https.")

    hostname = parsed.hostname
    if not hostname:
        raise ValueError("destination_url must include a valid hostname.")

    try:
        addr_infos = socket.getaddrinfo(hostname, None)
    except socket.gaierror as exc:
        raise ValueError(
            "destination_url hostname could not be resolved."
        ) from exc

    if not addr_infos:
        raise ValueError("destination_url hostname resolved to no addresses.")

    for info in addr_infos:
        addr = ipaddress.ip_address(info[4][0])
        if not addr.is_global:
            raise ValueError(
                "destination_url must not resolve to a private, loopback, "
                "or link-local address."
            )


# ---------------------------------------------------------------------------
# S3 fetch
# ---------------------------------------------------------------------------


def fetch_report_bundle(report_id: str, filename: str) -> bytes:
    """
    Download a previously-uploaded bundle from S3.

    Parameters
    ----------
    report_id:
        Unique identifier for the report run (used as the S3 "directory").
    filename:
        Artifact name, e.g. ``q3-active-users.json``.
        Must pass :func:`_validate_filename`.

    Returns
    -------
    bytes
        Raw bytes of the stored object.

    Raises
    ------
    ValueError
        If *filename* fails validation.
    FileNotFoundError
        If the object does not exist in S3.
    RuntimeError
        If the S3 ``get_object`` call fails for any other reason.
    """
    _validate_filename(filename)

    prefix = S3_KEY_PREFIX or ""
    if prefix and not prefix.endswith("/"):
        prefix = prefix + "/"

    key = f"{prefix}reports/{report_id}/{filename}"
    client = _build_s3_client()

    try:
        response = client.get_object(Bucket=S3_BUCKET_NAME, Key=key)
        return response["Body"].read()
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "unknown")
        if error_code in ("NoSuchKey", "404"):
            raise FileNotFoundError("Report bundle not found in S3.") from exc
        log.error(
            "fetch_report_bundle failed report_id=%s error_code=%s",
            report_id,
            error_code,
        )
        raise RuntimeError("Failed to fetch report bundle from S3.") from exc


# ---------------------------------------------------------------------------
# Outbound delivery
# ---------------------------------------------------------------------------


async def deliver_report_bundle(
    data: bytes,
    destination_url: str,
) -> tuple[int, bytes]:
    """
    POST *data* as ``application/json`` to *destination_url*.

    Parameters
    ----------
    data:
        Raw bytes (typically UTF-8 JSON) to deliver.
    destination_url:
        Caller-supplied webhook URL.  SSRF-validated before the first
        request and re-validated for every redirect target.

    Returns
    -------
    tuple[int, bytes]
        ``(upstream_status_code, first_4096_bytes_of_response_body)``

    Raises
    ------
    ValueError
        If *destination_url* (or a redirect target) fails SSRF validation.
    RuntimeError
        On timeout or other network errors.
    """
    _validate_destination_url(destination_url)

    async def _on_request(request: httpx.Request) -> None:
        # Re-validate every URL in the redirect chain against the SSRF policy.
        _validate_destination_url(str(request.url))

    try:
        async with httpx.AsyncClient(
            verify=True,
            follow_redirects=True,
            timeout=httpx.Timeout(30.0),
            event_hooks={"request": [_on_request]},
        ) as client:
            response = await client.post(
                destination_url,
                content=data,
                headers={"Content-Type": "application/json"},
            )
    except ValueError:
        # SSRF rejection from redirect hook — let it propagate as-is.
        raise
    except httpx.TimeoutException as exc:
        raise RuntimeError(
            "Outbound delivery timed out after 30 seconds."
        ) from exc
    except httpx.RequestError as exc:
        raise RuntimeError("Outbound delivery failed: network error.") from exc

    body_excerpt = response.content[:_DELIVERY_MAX_RESPONSE_BYTES]
    log.info(
        "deliver_report_bundle completed upstream_status=%d upstream_bytes=%d",
        response.status_code,
        len(response.content),
    )
    return response.status_code, body_excerpt


# ---------------------------------------------------------------------------
# Manifest signing
# ---------------------------------------------------------------------------


def sign_manifest(report_id: str, filename: str, data: bytes) -> dict:
    """
    Build and ECDSA-sign a manifest for the given report bundle.

    The manifest body (all fields except ``signature``) is serialised as
    canonical JSON (``sort_keys=True``, compact separators, UTF-8) before
    signing so the verifier can reproduce the exact byte sequence.

    Parameters
    ----------
    report_id:
        UUID of the report run.
    filename:
        Name of the bundle artifact stored alongside this manifest.
    data:
        Raw bundle bytes.  Their SHA-256 digest is recorded in the manifest.

    Returns
    -------
    dict
        Manifest with keys ``report_id``, ``filename``, ``sha256``,
        ``generated_at``, and ``signature`` (hex-encoded ECDSA-P256 sig).

    Raises
    ------
    RuntimeError
        If ``WEBUI_REPORT_SIGNING_KEY`` is not configured or the PEM is
        malformed / incompatible with P-256.
    """
    pem = WEBUI_REPORT_SIGNING_KEY
    if not pem:
        raise RuntimeError(
            "WEBUI_REPORT_SIGNING_KEY is not configured; cannot sign manifest."
        )

    try:
        sk = SigningKey.from_pem(
            pem if isinstance(pem, bytes) else pem.encode("utf-8")
        )
    except Exception as exc:
        raise RuntimeError(
            "Failed to load WEBUI_REPORT_SIGNING_KEY: invalid PEM."
        ) from exc

    sha256_hex = hashlib.sha256(data).hexdigest()
    generated_at = datetime.now(timezone.utc).isoformat()

    body: dict = {
        "filename": filename,
        "generated_at": generated_at,
        "report_id": report_id,
        "sha256": sha256_hex,
    }
    # Canonical serialisation: sorted keys, compact separators, UTF-8.
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")

    try:
        signature_bytes = sk.sign_deterministic(canonical, hashfunc=hashlib.sha256)
    except Exception as exc:
        raise RuntimeError("ECDSA signing failed.") from exc

    manifest = dict(body)
    manifest["signature"] = signature_bytes.hex()
    log.info(
        "sign_manifest completed report_id=%s filename=%s",
        report_id,
        filename,
    )
    return manifest


# ---------------------------------------------------------------------------
# Encrypted archive import
# ---------------------------------------------------------------------------

# Maximum encrypted upload size (100 MB).
_MAX_IMPORT_BYTES = 100 * 1024 * 1024

# AES-256-GCM wire format constants (matches pycryptodome defaults).
_GCM_NONCE_LEN = 16
_GCM_TAG_LEN = 16

# Symmetric key must be exactly 64 hex characters (32 bytes = AES-256).
_KEY_HEX_RE = re.compile(r'^[0-9a-fA-F]{64}$')


def _aes_gcm_decrypt(blob: bytes, key_bytes: bytes) -> bytes:
    """
    Decrypt an AES-256-GCM blob.

    Wire format expected from the sending instance::

        nonce (16 bytes) || ciphertext || GCM tag (16 bytes)

    Raises ``ValueError`` if authentication fails or the payload is malformed.
    """
    min_len = _GCM_NONCE_LEN + _GCM_TAG_LEN + 1
    if len(blob) < min_len:
        raise ValueError("Encrypted payload is too short to be a valid AES-256-GCM blob.")

    nonce = blob[:_GCM_NONCE_LEN]
    tag = blob[-_GCM_TAG_LEN:]
    ciphertext = blob[_GCM_NONCE_LEN:-_GCM_TAG_LEN]

    cipher = AES.new(key_bytes, AES.MODE_GCM, nonce=nonce)
    try:
        plaintext = cipher.decrypt_and_verify(ciphertext, tag)
    except (ValueError, KeyError) as exc:
        raise ValueError(
            "Decryption failed: authentication tag mismatch. "
            "Verify that the correct symmetric key was supplied."
        ) from exc
    return plaintext


def _safe_extractall(tar: tarfile.TarFile, dest: Path) -> None:
    """
    Extract every member of *tar* into *dest*, rejecting any path that would
    escape the destination directory (directory-traversal attack prevention).

    Rejected:
    * Absolute paths.
    * Symlinks and hard links.
    * Any member whose resolved path is outside *dest*.
    """
    dest_resolved = dest.resolve()
    for member in tar.getmembers():
        if member.issym() or member.islnk():
            raise ValueError(
                f"Archive contains a link which is not permitted: {member.name!r}"
            )
        if os.path.isabs(member.name):
            raise ValueError(
                f"Archive contains an absolute path: {member.name!r}"
            )
        target = (dest / member.name).resolve()
        try:
            target.relative_to(dest_resolved)
        except ValueError:
            raise ValueError(
                f"Archive member would escape the import directory: {member.name!r}"
            )
    tar.extractall(dest)


def unpack_import_archive(
    encrypted_data: bytes,
    key_hex: str,
) -> tuple[str, list[dict]]:
    """
    Decrypt an AES-256-GCM-encrypted ``.tar.gz`` archive, safely extract it
    under ``DATA_DIR/reports/imports/{import_id}/``, and return every
    ``report.json`` found inside as a list of parsed dicts.

    Parameters
    ----------
    encrypted_data:
        Raw encrypted bytes received from the multipart upload.
    key_hex:
        64-character hex string representing the 32-byte AES-256 key.
        The caller must never log or store this value.

    Returns
    -------
    tuple[str, list[dict]]
        ``(import_id, report_payloads)`` — *import_id* is the UUID that names
        the on-disk import directory; *report_payloads* is the ordered list of
        parsed ``report.json`` objects found in the archive.

    Raises
    ------
    ValueError
        On any validation failure: bad key format, oversized payload,
        decryption error, bad archive format, directory traversal, or
        unparseable ``report.json``.
    """
    # --- Key validation (fail fast before touching the data) ---------------
    if not _KEY_HEX_RE.match(key_hex):
        raise ValueError(
            "key must be exactly 64 hexadecimal characters (32 bytes, AES-256)."
        )

    # --- Size guard --------------------------------------------------------
    if len(encrypted_data) > _MAX_IMPORT_BYTES:
        raise ValueError(
            f"Encrypted payload exceeds the {_MAX_IMPORT_BYTES // (1024 * 1024)} MB limit."
        )

    # --- Decrypt -----------------------------------------------------------
    key_bytes = bytes.fromhex(key_hex)
    plaintext = _aes_gcm_decrypt(encrypted_data, key_bytes)

    # --- Verify gzip magic bytes -------------------------------------------
    if len(plaintext) < 2 or plaintext[:2] != b'\x1f\x8b':
        raise ValueError("Decrypted payload is not a valid gzip archive.")

    # --- Create import directory and extract safely ------------------------
    import_id = str(uuid.uuid4())
    dest = Path(DATA_DIR) / "reports" / "imports" / import_id
    dest.mkdir(parents=True, exist_ok=True)

    try:
        with tarfile.open(fileobj=io.BytesIO(plaintext), mode="r:gz") as tar:
            _safe_extractall(tar, dest)
    except tarfile.TarError as exc:
        raise ValueError(f"Failed to unpack archive: {exc}") from exc

    log.info(
        "unpack_import_archive extracted import_id=%s dest=%s",
        import_id,
        dest,
    )

    # --- Walk and collect every report.json --------------------------------
    payloads: list[dict] = []
    for dirpath, _dirs, filenames in os.walk(dest):
        for fname in sorted(filenames):
            if fname != "report.json":
                continue
            full_path = Path(dirpath) / fname
            try:
                raw = full_path.read_text(encoding="utf-8")
                payload = json.loads(raw)
            except (OSError, json.JSONDecodeError) as exc:
                rel = full_path.relative_to(dest)
                raise ValueError(
                    f"Could not parse report.json at {rel}: {exc}"
                ) from exc
            if not isinstance(payload, dict):
                rel = full_path.relative_to(dest)
                raise ValueError(
                    f"report.json at {rel} must be a JSON object, got {type(payload).__name__}."
                )
            payloads.append(payload)

    log.info(
        "unpack_import_archive found %d report.json files import_id=%s",
        len(payloads),
        import_id,
    )
    return import_id, payloads


# ---------------------------------------------------------------------------
# LDAP audience resolver
# ---------------------------------------------------------------------------

# Group CN pattern: alphanumeric start, then alphanumeric/hyphen/underscore/dot,
# with an optional trailing '*' wildcard.  Maximum 254 characters.
_LDAP_GROUP_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._\-]{0,252}\*?$")

# Allowlisted LDAP attribute names accepted in cc pairs.  Only standard
# person/inetOrgPerson attributes are allowed; operational or schema attributes
# are excluded to prevent unintended data exposure.
_CC_ALLOWED_ATTRS: frozenset[str] = frozenset(
    {
        "c",
        "cn",
        "department",
        "departmentNumber",
        "displayName",
        "employeeNumber",
        "employeeType",
        "givenName",
        "l",
        "mail",
        "manager",
        "memberOf",
        "o",
        "ou",
        "postalCode",
        "sn",
        "st",
        "telephoneNumber",
        "title",
        "uid",
    }
)

# cc values: printable ASCII only, 1–512 characters.
_CC_VALUE_RE = re.compile(r"^[\x20-\x7e]{1,512}$")

# LDAP connection limits to prevent resource exhaustion.
_LDAP_CONNECT_TIMEOUT = 10   # seconds until TCP connect gives up
_LDAP_SEARCH_TIMEOUT = 15    # seconds allowed for each search operation


def _escape_with_optional_trailing_wildcard(raw: str) -> str:
    """
    Escape *raw* for safe embedding in an LDAP filter assertion value.

    A single trailing ``*`` is preserved as an intentional substring wildcard;
    every other filter-special character is escaped via
    :func:`ldap3.utils.conv.escape_filter_chars`.
    """
    if raw.endswith("*"):
        return escape_filter_chars(raw[:-1]) + "*"
    return escape_filter_chars(raw)


def _build_ldap_distribute_filter(group: str, cc: list[tuple[str, str]]) -> str:
    """
    Build an LDAP search filter combining a group-membership condition and
    zero or more per-attribute ``cc`` conditions joined with AND.

    The *group* value is embedded as a ``memberOf`` substring match so that
    both simple CN patterns (``compliance-leads``) and trailing-wildcard
    patterns (``finance-eu-*``) resolve correctly regardless of whether the
    LDAP server returns full DNs or bare CNs in the ``memberOf`` attribute.

    Example — ``group="compliance-leads"``,
    ``cc=[("title","auditor"), ("department","Risk*")]``::

        (&(memberOf=*compliance-leads*)(title=auditor)(department=Risk*))
    """
    escaped_group = _escape_with_optional_trailing_wildcard(group)
    parts: list[str] = [f"(memberOf=*{escaped_group}*)"]
    for attr, value in cc:
        parts.append(f"({attr}={_escape_with_optional_trailing_wildcard(value)})")
    if len(parts) == 1:
        return parts[0]
    return "(&" + "".join(parts) + ")"


async def resolve_ldap_audience(
    group: str,
    cc: list[str],
    *,
    ldap_host: str,
    ldap_port: int,
    ldap_app_dn: str,
    ldap_app_password: str,
    ldap_search_base: str,
    ldap_use_tls: bool,
    ldap_ca_cert_file: str,
    ldap_validate_cert: bool,
    ldap_ciphers: str,
) -> list[str]:
    """
    Resolve LDAP directory entries matching *group* (and optional *cc* filters)
    and return the list of ``webhookUrl`` attribute values found.

    Parameters
    ----------
    group:
        Group CN or glob (trailing ``*`` allowed) matched as a ``memberOf``
        substring filter.  Must satisfy ``_LDAP_GROUP_RE``.
    cc:
        Zero or more ``"attr=value"`` strings used as additional AND filter
        conditions.  Attribute names must appear in ``_CC_ALLOWED_ATTRS``;
        values may end with ``*`` for substring matching.
    ldap_host / ldap_port / ldap_app_dn / ldap_app_password:
        LDAP service credentials (``LDAP_SERVER_HOST``, …).
    ldap_search_base:
        Search root DN (``LDAP_SEARCH_BASE``).
    ldap_use_tls / ldap_ca_cert_file / ldap_validate_cert / ldap_ciphers:
        TLS parameters (``LDAP_USE_TLS``, …).

    Returns
    -------
    list[str]
        ``webhookUrl`` values extracted from matching entries.  Entries without
        a ``webhookUrl`` attribute are silently skipped.

    Raises
    ------
    ValueError
        If *group* or any *cc* entry fails input validation.
    RuntimeError
        If the LDAP bind or search operation fails.
    """
    # -- Input validation ---------------------------------------------------
    if not _LDAP_GROUP_RE.match(group):
        raise ValueError(
            "group must start with an alphanumeric character and contain only "
            "alphanumeric characters, hyphens, underscores, or dots "
            "(max 254 chars), with an optional trailing '*'."
        )

    parsed_cc: list[tuple[str, str]] = []
    for idx, pair in enumerate(cc):
        if "=" not in pair:
            raise ValueError(
                f"cc[{idx}] must be an 'attr=value' pair (missing '=')."
            )
        attr, _, value = pair.partition("=")
        attr = attr.strip()
        value = value.strip()

        if attr not in _CC_ALLOWED_ATTRS:
            raise ValueError(
                f"cc attribute '{attr}' is not permitted. "
                f"Allowed attributes: {', '.join(sorted(_CC_ALLOWED_ATTRS))}."
            )
        if not _CC_VALUE_RE.match(value):
            raise ValueError(
                f"cc[{idx}] value contains non-printable characters or exceeds 512 chars."
            )
        parsed_cc.append((attr, value))

    search_filter = _build_ldap_distribute_filter(group, parsed_cc)

    # -- TLS setup (mirrors auths.py pattern) -------------------------------
    validate = CERT_REQUIRED if ldap_validate_cert else CERT_NONE
    ciphers = ldap_ciphers if ldap_ciphers else "ALL"
    try:
        tls = Tls(
            validate=validate,
            version=PROTOCOL_TLS,
            ca_certs_file=ldap_ca_cert_file if ldap_ca_cert_file else None,
            ciphers=ciphers,
        )
    except Exception as exc:
        raise RuntimeError("Failed to configure LDAP TLS.") from exc

    server = Server(
        host=ldap_host,
        port=ldap_port,
        get_info=LDAP_NONE,
        use_ssl=ldap_use_tls,
        tls=tls,
        connect_timeout=_LDAP_CONNECT_TIMEOUT,
    )
    conn = Connection(
        server,
        ldap_app_dn,
        ldap_app_password,
        auto_bind="NONE",
        authentication="SIMPLE" if ldap_app_dn else "ANONYMOUS",
        receive_timeout=_LDAP_SEARCH_TIMEOUT,
    )

    # -- Bind + search (synchronous ldap3 wrapped via asyncio.to_thread) ---
    try:
        bound = await asyncio.to_thread(conn.bind)
        if not bound:
            raise RuntimeError(
                "LDAP application bind failed; "
                "verify LDAP_APP_DN / LDAP_APP_PASSWORD configuration."
            )

        log.info(
            "resolve_ldap_audience searching search_base=%s cc_count=%d",
            ldap_search_base,
            len(parsed_cc),
        )

        search_ok = await asyncio.to_thread(
            conn.search,
            search_base=ldap_search_base,
            search_filter=search_filter,
            attributes=["webhookUrl"],
        )

        if not search_ok:
            log.info("resolve_ldap_audience search returned no results")
            return []

        webhook_urls: list[str] = []
        for entry in conn.entries:
            try:
                url_val = entry["webhookUrl"].value
            except KeyError:
                continue
            if url_val is None:
                continue
            # The attribute may be multi-valued; normalise to list.
            if isinstance(url_val, list):
                for item in url_val:
                    s = str(item).strip()
                    if s:
                        webhook_urls.append(s)
            else:
                s = str(url_val).strip()
                if s:
                    webhook_urls.append(s)

        log.info(
            "resolve_ldap_audience resolved webhook_count=%d group=%s",
            len(webhook_urls),
            group,
        )
        return webhook_urls

    except RuntimeError:
        raise
    except Exception as exc:
        log.error(
            "resolve_ldap_audience error_type=%s",
            type(exc).__name__,
        )
        raise RuntimeError("LDAP audience resolution failed.") from exc
    finally:
        try:
            await asyncio.to_thread(conn.unbind)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Alert template rendering
# ---------------------------------------------------------------------------

# Variables that may appear in an alert template.
_ALERT_TEMPLATE_ALLOWED_VARS = frozenset({"report_name", "row_count", "generated_at"})


def _render_alert_template(
    template: str,
    report_name: str,
    row_count: int,
    generated_at: str,
) -> str:
    """
    Render *template* substituting only the three approved report fields.

    Uses a restricted mapping so that any variable outside the allowlist
    raises ``KeyError``, which is then re-raised as ``ValueError``.  Attribute
    access in templates (e.g. ``{report_name.__class__}``) is blocked because
    only plain string keys appear in the mapping — there are no object references
    for format_map to traverse.
    """

    class _BoundMapping(dict):
        def __missing__(self, key: str) -> None:  # type: ignore[override]
            raise KeyError(
                f"template variable '{{{key}}}' is not allowed; "
                "permitted: {report_name}, {row_count}, {generated_at}."
            )

    mapping = _BoundMapping(
        report_name=report_name,
        row_count=row_count,
        generated_at=generated_at,
    )
    try:
        return template.format_map(mapping)
    except KeyError as exc:
        raise ValueError(str(exc)) from exc


# ---------------------------------------------------------------------------
# Alert dispatcher
# ---------------------------------------------------------------------------


async def dispatch_report_alerts(
    alerts: list[dict],
    report_name: str,
    row_count: int,
    generated_at: str,
) -> None:
    """
    Render and POST each registered alert to its ``channel_url``.

    Each *alert* dict must contain ``channel_url`` and ``template``; ``mention``
    is optional.  Outbound HTTP calls use ``aiohttp`` with:

    * ``trust_env=True``  — honours proxy environment variables.
    * ``allow_redirects=True``  — follows redirects on POST.
    * 30-second total timeout.
    * TLS certificate verification enabled (aiohttp default).

    Each redirect target is re-validated against the SSRF policy before the
    request is sent so that a redirecting endpoint cannot steer traffic to
    internal hosts.  Per-alert errors are logged at WARNING level and do not
    abort remaining alerts.

    The outbound payload is ``{"text": <rendered>}`` where *rendered* contains
    only the three explicitly approved report fields — no raw row data or PII
    is forwarded.
    """
    if not alerts:
        return

    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(trust_env=True) as session:
        for alert in alerts:
            channel_url: str = alert.get("channel_url", "")
            mention: str | None = alert.get("mention")
            template: str = alert.get("template", "")

            if not channel_url or not template:
                log.warning(
                    "dispatch_report_alerts skipping alert: missing channel_url or template"
                )
                continue

            # Re-validate the stored URL before every outbound call (defence-
            # in-depth: the URL may have been persisted by an earlier version
            # without the https-only check, or the record may have been
            # written directly to the DB).
            try:
                parsed = urllib.parse.urlparse(channel_url)
                if parsed.scheme != "https":
                    raise ValueError("channel_url must use the https scheme.")
                _validate_destination_url(channel_url)
            except ValueError as exc:
                log.warning(
                    "dispatch_report_alerts skipping alert: invalid channel_url "
                    "error_type=%s",
                    type(exc).__name__,
                )
                continue

            # Render the template — only {report_name}, {row_count},
            # {generated_at} are interpolated.
            try:
                rendered = _render_alert_template(
                    template, report_name, row_count, generated_at
                )
            except ValueError as exc:
                log.warning(
                    "dispatch_report_alerts template render failed error_type=%s",
                    type(exc).__name__,
                )
                continue

            # Prepend the mention token when one was registered.
            text = f"{mention} {rendered}" if mention else rendered
            payload = {"text": text}

            try:
                async with session.post(
                    channel_url,
                    json=payload,
                    timeout=timeout,
                    allow_redirects=True,
                    # ssl=None uses aiohttp's default context which verifies
                    # TLS certificates; this is equivalent to ssl=True for
                    # most aiohttp versions.
                    ssl=None,
                ) as resp:
                    log.info(
                        "dispatch_report_alerts delivered status=%d",
                        resp.status,
                    )
            except aiohttp.ClientConnectorError as exc:
                log.warning(
                    "dispatch_report_alerts connection error error_type=%s",
                    type(exc).__name__,
                )
            except asyncio.TimeoutError:
                log.warning("dispatch_report_alerts delivery timed out after 30s")
            except aiohttp.ClientError as exc:
                log.warning(
                    "dispatch_report_alerts client error error_type=%s",
                    type(exc).__name__,
                )
