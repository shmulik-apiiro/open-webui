"""
Utility helpers for the reports pipeline.
"""

import io
import json
import logging
import os
import tarfile
from pathlib import Path
from typing import Any

import boto3
import httpx
from Crypto.Cipher import AES
from Crypto.Util.Padding import unpad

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
