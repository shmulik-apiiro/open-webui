"""
Utility helpers for the compliance-report pipeline.

Kept intentionally self-contained so the report upload flow does not depend
on the generic StorageProvider abstraction used by the rest of the app.
"""

import ipaddress
import logging
import re
import socket
import urllib.parse

import boto3
import httpx
from botocore.config import Config
from botocore.exceptions import ClientError

from open_webui.config import (
    S3_ACCESS_KEY_ID,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_KEY_PREFIX,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
)

# Maximum bytes of the upstream response body returned to the caller.
_DELIVERY_MAX_RESPONSE_BYTES = 4096

log = logging.getLogger(__name__)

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
