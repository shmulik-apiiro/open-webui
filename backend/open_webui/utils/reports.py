"""
Utility helpers for the reports pipeline.
"""

import logging
from typing import Any

import boto3

from open_webui.config import (
    S3_ACCESS_KEY_ID,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_KEY_PREFIX,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
)

log = logging.getLogger(__name__)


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
