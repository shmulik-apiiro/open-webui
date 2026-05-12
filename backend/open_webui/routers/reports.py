import asyncio
import csv
import io
import ipaddress
import logging
import re
import time
import urllib.parse
from typing import Optional

import boto3
import httpx
from botocore.config import Config as BotocoreConfig
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, field_validator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.config import (
    S3_ACCESS_KEY_ID,
    S3_ADDRESSING_STYLE,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
    S3_USE_ACCELERATE_ENDPOINT,
)
from open_webui.internal.db import get_async_session
from open_webui.models.reports import ReportDefinitionForm, ReportDefinitions
from open_webui.utils.auth import get_admin_user

log = logging.getLogger(__name__)

router = APIRouter()

####################
# Security: allowed columns and WHERE clause validation
####################

_CHAT_MESSAGE_COLUMNS = frozenset(
    {
        "id",
        "chat_id",
        "user_id",
        "role",
        "parent_id",
        "model_id",
        "done",
        "created_at",
        "updated_at",
    }
)

# Patterns that must never appear in a WHERE clause (injection vectors).
_FORBIDDEN = re.compile(
    r"""
    (--|/\*|\*/|;          # comment tokens and statement terminator
    |\bUNION\b|\bINSERT\b|\bUPDATE\b|\bDELETE\b
    |\bDROP\b|\bCREATE\b|\bALTER\b|\bTRUNCATE\b
    |\bEXEC\b|\bEXECUTE\b|\bCALL\b
    |\bINTO\b|\bOUTFILE\b|\bDUMPFILE\b
    |\bXP_\b|\\x[0-9a-fA-F]  # xp_ extended procs, hex escapes
    |\bSLEEP\b|\bBENCHMARK\b|\bWAITFOR\b  # blind timing attacks
    )
    """,
    re.IGNORECASE | re.VERBOSE,
)

# Only tokens that belong in a safe WHERE predicate are allowed.
_ALLOWED_TOKEN = re.compile(
    r"""^(
        # identifiers / keywords
        [a-zA-Z_][a-zA-Z0-9_]*
        # numbers (int / float / negative)
        |-?\d+(\.\d+)?
        # ISO-8601-ish quoted strings (single-quoted, no backslash escapes)
        |'[^'\\]*'
        # comparison / logical operators
        |=|!=|<>|<=|>=|<|>
        |\bAND\b|\bOR\b|\bNOT\b
        |\bLIKE\b|\bILIKE\b|\bIN\b|\bIS\b|\bNULL\b|\bBETWEEN\b
        |\bTRUE\b|\bFALSE\b
        # structural
        |\(|\)|,
        # whitespace (ignored as a token itself)
        |\s+
    )$""",
    re.IGNORECASE | re.VERBOSE,
)

_PREVIEW_LIMIT = 200


def _validate_where_clause(where_clause: str) -> None:
    """Raise HTTPException if where_clause contains disallowed constructs."""
    if not where_clause or not where_clause.strip():
        return

    if _FORBIDDEN.search(where_clause):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="where_clause contains forbidden SQL construct.",
        )

    # Tokenise and check each token against the allowlist.
    for token in re.findall(r"'[^'\\]*'|\S+", where_clause):
        if not _ALLOWED_TOKEN.match(token):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"where_clause contains disallowed token: {token!r}",
            )

    # All bare identifiers that look like column refs must be known columns.
    for ident in re.findall(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\b", where_clause):
        if (
            ident.upper()
            not in {
                "AND", "OR", "NOT", "LIKE", "ILIKE", "IN", "IS",
                "NULL", "BETWEEN", "TRUE", "FALSE",
            }
            and ident not in _CHAT_MESSAGE_COLUMNS
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Unknown column in where_clause: {ident!r}",
            )


def _validate_columns(columns: Optional[list[str]]) -> list[str]:
    """Return a validated column list, defaulting to all safe columns."""
    if not columns:
        return list(_CHAT_MESSAGE_COLUMNS)
    unknown = [c for c in columns if c not in _CHAT_MESSAGE_COLUMNS]
    if unknown:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Unknown columns requested: {unknown}",
        )
    return columns


####################
# Request / Response models
####################

class ReportPreviewRequest(ReportDefinitionForm):
    @field_validator("name")
    @classmethod
    def name_non_empty(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("name must not be empty")
        return v.strip()


class ReportPreviewResponse(BaseModel):
    columns: list[str]
    rows: list[dict]
    total: int


####################
# Endpoints
####################

@router.post("/run/preview", response_model=ReportPreviewResponse)
async def preview_report(
    form_data: ReportPreviewRequest,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    _validate_where_clause(form_data.where_clause or "")
    safe_columns = _validate_columns(form_data.columns)

    # Build column projection from validated allowlist — safe to interpolate.
    col_list = ", ".join(safe_columns)
    where_sql = (
        f"WHERE {form_data.where_clause.strip()}" if form_data.where_clause and form_data.where_clause.strip() else ""
    )
    sql = text(f"SELECT {col_list} FROM chat_message {where_sql} LIMIT {_PREVIEW_LIMIT}")  # noqa: S608

    log.info(
        "report_preview user_id=%s name=%r columns=%r where_clause=[REDACTED]",
        user.id,
        form_data.name,
        safe_columns,
    )

    try:
        result = await db.execute(sql)
    except Exception as exc:
        log.warning("report_preview query failed user_id=%s error=%s", user.id, exc)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Query execution failed. Check your where_clause syntax.",
        ) from exc

    keys = list(result.keys())
    rows = [dict(zip(keys, row)) for row in result.fetchall()]

    return ReportPreviewResponse(columns=keys, rows=rows, total=len(rows))


####################
# S3 helpers
####################

def _make_s3_client():
    config = BotocoreConfig(
        s3={
            "use_accelerate_endpoint": S3_USE_ACCELERATE_ENDPOINT,
            "addressing_style": S3_ADDRESSING_STYLE,
        },
        request_checksum_calculation="when_required",
        response_checksum_validation="when_required",
        connect_timeout=5,
        read_timeout=30,
    )
    if S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY:
        return boto3.client(
            "s3",
            region_name=S3_REGION_NAME,
            endpoint_url=S3_ENDPOINT_URL,
            aws_access_key_id=S3_ACCESS_KEY_ID,
            aws_secret_access_key=S3_SECRET_ACCESS_KEY,
            config=config,
        )
    return boto3.client(
        "s3",
        region_name=S3_REGION_NAME,
        endpoint_url=S3_ENDPOINT_URL,
        config=config,
    )


def _sanitize_s3_name(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_\-]", "_", name)[:128]


def _upload_report_csv(rows: list[dict], columns: list[str], report_name: str) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    csv_bytes = buf.getvalue().encode("utf-8")

    safe_name = _sanitize_s3_name(report_name)
    key = f"reports/{safe_name}/{int(time.time())}.csv"

    _make_s3_client().put_object(
        Bucket=S3_BUCKET_NAME,
        Key=key,
        Body=csv_bytes,
        ContentType="text/csv",
    )
    return f"s3://{S3_BUCKET_NAME}/{key}"


####################
# Webhook helpers
####################

_BLOCKED_NETWORKS = [
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("0.0.0.0/8"),
    ipaddress.ip_network("240.0.0.0/4"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
]


def _validate_webhook_url(url: str) -> None:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https":
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="webhook_url must use HTTPS.",
        )
    host = parsed.hostname
    if not host:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="webhook_url has no valid hostname.",
        )
    try:
        addr = ipaddress.ip_address(host)
        if any(addr in net for net in _BLOCKED_NETWORKS):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="webhook_url must not target a private or reserved address.",
            )
    except ValueError:
        pass  # hostname, not an IP literal


async def _fire_webhook(report_id: str, webhook_url: str, payload: dict) -> None:
    try:
        async with httpx.AsyncClient(verify=True, follow_redirects=True, timeout=10.0) as client:
            resp = await client.post(webhook_url, json=payload)
            if resp.status_code >= 400:
                log.warning(
                    "report_webhook non-2xx report_id=%s status=%d",
                    report_id,
                    resp.status_code,
                )
    except Exception as exc:
        log.warning("report_webhook dispatch failed report_id=%s error=%s", report_id, exc)


####################
# Run endpoint
####################

class ReportRunResponse(BaseModel):
    s3_uri: str
    row_count: int


@router.post("/{id}/run", response_model=ReportRunResponse)
async def run_report(
    id: str,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if not S3_BUCKET_NAME:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="S3 export is not configured on this instance.",
        )

    definition = await ReportDefinitions.get_by_id(id, db=db)
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Report not found.")

    _validate_where_clause(definition.where_clause or "")
    safe_columns = _validate_columns(definition.columns)

    col_list = ", ".join(safe_columns)
    where_sql = (
        f"WHERE {definition.where_clause.strip()}"
        if definition.where_clause and definition.where_clause.strip()
        else ""
    )
    sql = text(f"SELECT {col_list} FROM chat_message {where_sql}")  # noqa: S608

    log.info(
        "report_run user_id=%s report_id=%s name=%r columns=%r where_clause=[REDACTED]",
        user.id,
        id,
        definition.name,
        safe_columns,
    )

    try:
        result = await db.execute(sql)
    except Exception as exc:
        log.warning("report_run query failed user_id=%s report_id=%s error=%s", user.id, id, exc)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Query execution failed. Check the report's where_clause syntax.",
        ) from exc

    keys = list(result.keys())
    rows = [dict(zip(keys, row)) for row in result.fetchall()]

    try:
        s3_uri = _upload_report_csv(rows, keys, definition.name)
    except Exception as exc:
        log.warning("report_run s3 upload failed user_id=%s report_id=%s", user.id, id)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="CSV upload to S3 failed.",
        ) from exc

    log.info(
        "report_run complete user_id=%s report_id=%s row_count=%d s3_uri=%s",
        user.id,
        id,
        len(rows),
        s3_uri,
    )

    if definition.webhook_url:
        _validate_webhook_url(definition.webhook_url)
        asyncio.create_task(
            _fire_webhook(
                id,
                definition.webhook_url,
                {
                    "report_id": id,
                    "name": definition.name,
                    "s3_uri": s3_uri,
                    "row_count": len(rows),
                },
            )
        )

    return ReportRunResponse(s3_uri=s3_uri, row_count=len(rows))
