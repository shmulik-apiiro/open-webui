"""
Utility helpers for the reports pipeline.
"""

import logging
from typing import Any

import boto3
import httpx

from open_webui.config import (
    S3_ACCESS_KEY_ID,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_KEY_PREFIX,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
)

log = logging.getLogger(__name__)

_DELIVER_TIMEOUT = 30.0  # seconds
_BODY_PREVIEW_BYTES = 4096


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
    """Fetch the S3 bundle for *report_id* and POST it to *destination_url*.

    The function looks up all objects stored under::

        {S3_KEY_PREFIX}reports/{report_id}/

    and POSTs the first (and typically only) object it finds as
    ``application/json`` to *destination_url*.  The outbound call follows
    redirects and allows the upstream endpoint up to 30 seconds to respond.

    Parameters
    ----------
    report_id:
        UUID used when :func:`upload_report_bundle` stored the artifact.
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
        If no S3 objects are found under the expected prefix.
    httpx.HTTPError
        Propagated if the outbound POST itself fails at the network/transport
        level (e.g. connection refused, TLS error).
    """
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

    # Take the lexicographically first key (upload_report_bundle stores exactly
    # one file per report_id, but be defensive).
    target_key = sorted(obj["Key"] for obj in objects)[0]
    log.info("Delivering report bundle s3://%s/%s → %s", S3_BUCKET_NAME, target_key, destination_url)

    get_resp = s3.get_object(Bucket=S3_BUCKET_NAME, Key=target_key)
    bundle_bytes: bytes = get_resp["Body"].read()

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
