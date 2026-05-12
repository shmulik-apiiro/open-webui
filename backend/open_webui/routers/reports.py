import asyncio
import csv
import io
import logging
import re
import time
from typing import Any

import httpx

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel
from sqlalchemy import select, text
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
from open_webui.models.reports import ReportDefinition, ReportDefinitionModel
from open_webui.utils.auth import get_admin_user

log = logging.getLogger(__name__)

router = APIRouter()

_PREVIEW_LIMIT = 200

# Strong references to in-flight fire-and-forget tasks so they aren't GC'd early.
_background_tasks: set = set()


# ---------------------------------------------------------------------------
# S3 helpers
# ---------------------------------------------------------------------------


def _make_s3_client():
    config = Config(
        s3={
            'use_accelerate_endpoint': S3_USE_ACCELERATE_ENDPOINT,
            'addressing_style': S3_ADDRESSING_STYLE,
        },
        request_checksum_calculation='when_required',
        response_checksum_validation='when_required',
    )
    if S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY:
        return boto3.client(
            's3',
            region_name=S3_REGION_NAME,
            endpoint_url=S3_ENDPOINT_URL,
            aws_access_key_id=S3_ACCESS_KEY_ID,
            aws_secret_access_key=S3_SECRET_ACCESS_KEY,
            config=config,
        )
    return boto3.client(
        's3',
        region_name=S3_REGION_NAME,
        endpoint_url=S3_ENDPOINT_URL,
        config=config,
    )


def _upload_report_csv(report_name: str, csv_bytes: bytes) -> str:
    """Upload *csv_bytes* to S3 and return the ``s3://`` URI."""
    safe_name = re.sub(r'[^a-zA-Z0-9_\-]', '_', report_name)
    key = f'reports/{safe_name}/{int(time.time())}.csv'
    s3 = _make_s3_client()
    try:
        s3.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=key,
            Body=csv_bytes,
            ContentType='text/csv',
        )
    except ClientError as exc:
        raise RuntimeError(f'S3 upload failed: {exc}')
    return f's3://{S3_BUCKET_NAME}/{key}'


# ---------------------------------------------------------------------------
# Webhook helper
# ---------------------------------------------------------------------------


async def _fire_webhook(
    webhook_url: str,
    report_id: str,
    name: str,
    s3_uri: str,
    row_count: int,
) -> None:
    payload = {
        'report_id': report_id,
        'name': name,
        's3_uri': s3_uri,
        'row_count': row_count,
    }
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=10.0) as client:
            await client.post(webhook_url, json=payload)
    except Exception as exc:
        log.warning('Webhook POST to %s failed: %s', webhook_url, exc)


# ---------------------------------------------------------------------------
# Response schema
# ---------------------------------------------------------------------------


class RunReportResponse(BaseModel):
    s3_uri: str


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.post('/run/preview', response_model=list[dict[str, Any]])
async def preview_report(
    form: ReportDefinitionModel,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    where_clause = (form.where_clause or '').strip()

    if where_clause:
        sql = text(f'SELECT * FROM chat_message WHERE {where_clause} LIMIT {_PREVIEW_LIMIT}')
    else:
        sql = text(f'SELECT * FROM chat_message LIMIT {_PREVIEW_LIMIT}')

    try:
        result = await db.execute(sql)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f'Query error: {exc}',
        )

    keys = list(result.keys())
    return [dict(zip(keys, row)) for row in result.fetchall()]


@router.post('/{report_id}/run', response_model=RunReportResponse)
async def run_report(
    report_id: str,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    if not S3_BUCKET_NAME:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail='S3 storage is not configured',
        )

    # Fetch saved definition
    fetch = await db.execute(
        select(ReportDefinition).where(ReportDefinition.id == report_id)
    )
    definition = fetch.scalar_one_or_none()
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Report not found')

    # Execute the query against chat_message
    where_clause = (definition.where_clause or '').strip()
    if where_clause:
        sql = text(f'SELECT * FROM chat_message WHERE {where_clause}')
    else:
        sql = text('SELECT * FROM chat_message')

    try:
        query_result = await db.execute(sql)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f'Query error: {exc}',
        )

    keys = list(query_result.keys())
    rows = query_result.fetchall()

    # Serialize to CSV in-memory
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(keys)
    writer.writerows(rows)
    csv_bytes = buf.getvalue().encode('utf-8')

    # Upload via blocking boto3 call offloaded to the thread pool
    try:
        s3_uri = await run_in_threadpool(_upload_report_csv, definition.name, csv_bytes)
    except RuntimeError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=str(exc),
        )

    webhook_url = (definition.webhook_url or '').strip()
    if webhook_url:
        task = asyncio.create_task(
            _fire_webhook(webhook_url, report_id, definition.name, s3_uri, len(rows))
        )
        _background_tasks.add(task)
        task.add_done_callback(_background_tasks.discard)

    return RunReportResponse(s3_uri=s3_uri)
