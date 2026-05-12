import asyncio
import csv
import io
import json
import logging
import os
import pathlib
import re
import tarfile
import tempfile
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from ssl import CERT_NONE, CERT_REQUIRED, PROTOCOL_TLS
from typing import Any

import boto3
import httpx
import requests
from google.cloud import storage as gcs_storage
from google.cloud.exceptions import GoogleCloudError as GCSError
from ldap3 import BASE, Connection, NONE as LDAP_GET_INFO_NONE, Server, Tls
from ldap3.utils.conv import escape_filter_chars
from botocore.config import Config
from botocore.exceptions import ClientError
from fastapi import APIRouter, Depends, HTTPException, Request, UploadFile, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse
from PIL import Image, ImageDraw, ImageFont
from pydantic import BaseModel
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession
from starlette.background import BackgroundTask

from open_webui.config import (
    GCS_BUCKET_NAME,
    REPORTS_STORAGE_BACKEND,
    S3_ACCESS_KEY_ID,
    S3_ADDRESSING_STYLE,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
    S3_USE_ACCELERATE_ENDPOINT,
)
from open_webui.internal.db import get_async_session
from open_webui.models.reports import (
    ReportDefinition,
    ReportDefinitionModel,
    ReportDefinitions,
    ReportImportFiles,
)
from open_webui.utils.auth import get_admin_user

log = logging.getLogger(__name__)

router = APIRouter()

_PREVIEW_LIMIT = 200

# Directory under which per-report template files are stored.
_TEMPLATES_BASE = pathlib.Path('/var/lib/open-webui/reports/templates')

# Directory under which per-report bundle archives are served.
_BUNDLES_BASE = pathlib.Path('/var/lib/open-webui/reports')

# Only these three filenames are accepted from uploaded template archives.
_ALLOWED_TEMPLATE_FILES = frozenset({'cover.html', 'logo.png', 'style.css'})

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


def _upload_report_gcs(report_name: str, csv_bytes: bytes) -> str:
    """Upload *csv_bytes* to GCS and return the ``gs://`` URI."""
    safe_name = re.sub(r'[^a-zA-Z0-9_\-]', '_', report_name)
    key = f'reports/{safe_name}/{int(time.time())}.csv'
    try:
        client = gcs_storage.Client()
        bucket = client.bucket(GCS_BUCKET_NAME)
        blob = bucket.blob(key)
        blob.upload_from_string(csv_bytes, content_type='text/csv')
    except GCSError as exc:
        raise RuntimeError(f'GCS upload failed: {exc}')
    return f'gs://{GCS_BUCKET_NAME}/{key}'


def _upload_report(report_name: str, csv_bytes: bytes) -> str:
    """Dispatch to the configured storage backend and return the storage URI."""
    backend = (REPORTS_STORAGE_BACKEND or 's3').lower()
    if backend == 's3':
        return _upload_report_csv(report_name, csv_bytes)
    if backend == 'gcs':
        return _upload_report_gcs(report_name, csv_bytes)
    raise ValueError(f'Unknown REPORTS_STORAGE_BACKEND: {backend!r}')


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
# Bundle helpers
# ---------------------------------------------------------------------------


def _safe_extract_templates(raw: bytes, dest: pathlib.Path) -> None:
    """Extract only the three allowed template files from a .tar.gz archive.

    Rejects absolute paths, ``..`` components, symlinks, and any filename not
    in *_ALLOWED_TEMPLATE_FILES* so a malicious archive cannot escape *dest*.
    """
    dest.mkdir(parents=True, exist_ok=True)
    try:
        with tarfile.open(fileobj=io.BytesIO(raw), mode='r:gz') as tar:
            for member in tar.getmembers():
                # Reject absolute paths and any path component that is "..".
                if member.name.startswith('/') or '..' in member.name.split('/'):
                    continue
                # Accept only regular files with one of the three allowed names.
                bare = pathlib.PurePosixPath(member.name).name
                if bare not in _ALLOWED_TEMPLATE_FILES or not member.isreg():
                    continue
                # Rewrite to a flat (no-subdirectory) name before extraction.
                member.name = bare
                tar.extract(member, path=str(dest))
    except tarfile.TarError as exc:
        raise ValueError(f'Invalid tar archive: {exc}') from exc


def _classify_member(parts: tuple[str, ...]) -> str | None:
    """Return the normalised arcname for an archive member, or ``None`` to skip.

    Accepts both flat layouts (``report_definitions.json`` at the root) and
    archives wrapped in a single leading directory, e.g. those produced by
    ``tar -czf export.tar.gz export/``.  Only one level of stripping is
    attempted so deeper nesting is still rejected.
    """
    for offset in (0, 1):
        p = parts[offset:]
        if not p:
            continue
        if p == ('report_definitions.json',):
            return 'report_definitions.json'
        if len(p) == 2 and p[0] == 'csv_outputs' and p[1].endswith('.csv'):
            return f'csv_outputs/{p[1]}'
        if len(p) == 2 and p[0] == 'templates' and p[1] in _ALLOWED_TEMPLATE_FILES:
            return f'templates/{p[1]}'
    return None


def _safe_extract_import(raw: bytes, dest: pathlib.Path) -> None:
    """Unpack an import archive into *dest* with strict path validation.

    Only three categories of member are extracted:
    * ``report_definitions.json`` — the definition manifest
    * ``csv_outputs/<name>.csv`` — previous report outputs
    * ``templates/<name>`` — one of the three allowed branding files

    Absolute paths, ``..`` components, symlinks, device nodes, and anything
    that would land outside *dest* are silently dropped.
    """
    dest.mkdir(parents=True, exist_ok=True)
    (dest / 'csv_outputs').mkdir(exist_ok=True)
    (dest / 'templates').mkdir(exist_ok=True)
    try:
        with tarfile.open(fileobj=io.BytesIO(raw), mode='r:gz') as tar:
            for member in tar.getmembers():
                if member.name.startswith('/') or '..' in member.name.split('/'):
                    continue
                if not member.isreg():
                    continue
                parts = tuple(pathlib.PurePosixPath(member.name).parts)
                arcname = _classify_member(parts)
                if arcname is None:
                    continue
                # Belt-and-suspenders: confirm resolved destination stays inside dest.
                out = (dest / arcname).resolve()
                try:
                    out.relative_to(dest.resolve())
                except ValueError:
                    continue
                member.name = arcname
                tar.extract(member, path=str(dest))
    except tarfile.TarError as exc:
        raise ValueError(f'Invalid tar archive: {exc}') from exc


def _render_chart(rows: list, col_names: list[str]) -> bytes:
    """Return PNG bytes of a daily row-count bar chart built with Pillow."""
    try:
        ts_idx = col_names.index('created_at')
    except ValueError:
        ts_idx = None

    day_counts: Counter = Counter()
    if ts_idx is not None:
        for row in rows:
            raw_ts = row[ts_idx]
            if raw_ts is None:
                continue
            ts = int(raw_ts)
            # created_at is stored as Unix seconds; guard against milliseconds.
            if ts > 10_000_000_000:
                ts //= 1000
            day = datetime.fromtimestamp(ts, tz=timezone.utc).date()
            day_counts[day] += 1

    W, H = 800, 400
    ML, MR, MT, MB = 60, 20, 40, 80  # left / right / top / bottom margins

    img = Image.new('RGB', (W, H), 'white')
    draw = ImageDraw.Draw(img)
    font = ImageFont.load_default()

    chart_w = W - ML - MR
    chart_h = H - MT - MB

    draw.text((ML, 10), 'Daily Row Count', fill='black', font=font)

    if not day_counts:
        draw.text((ML, MT + chart_h // 2), 'No timestamp data', fill='#999', font=font)
        buf = io.BytesIO()
        img.save(buf, format='PNG')
        return buf.getvalue()

    days = sorted(day_counts.keys())
    counts = [day_counts[d] for d in days]
    max_count = max(counts)
    n = len(days)

    bar_slot = max(1, chart_w // n)
    bar_w = max(1, bar_slot - 4)

    # Horizontal gridlines + Y-axis labels
    for pct in (0, 25, 50, 75, 100):
        y = MT + chart_h - int(chart_h * pct / 100)
        draw.line([(ML, y), (ML + chart_w, y)], fill='#e0e0e0')
        draw.text((2, y - 6), str(int(max_count * pct / 100)), fill='#666', font=font)

    # Bars + X-axis date labels
    for i, (day, count) in enumerate(zip(days, counts)):
        bar_h = int(chart_h * count / max_count) if max_count else 0
        x0 = ML + i * bar_slot
        x1 = x0 + bar_w
        y0 = MT + chart_h - bar_h
        y1 = MT + chart_h
        draw.rectangle([x0, y0, x1, y1], fill='#4472C4')
        draw.text((x0, H - MB + 4), day.strftime('%m/%d'), fill='black', font=font)

    # Axes
    draw.line([(ML, MT), (ML, MT + chart_h)], fill='black', width=2)
    draw.line([(ML, MT + chart_h), (ML + chart_w, MT + chart_h)], fill='black', width=2)

    buf = io.BytesIO()
    img.save(buf, format='PNG')
    return buf.getvalue()


def _build_bundle(
    report_name: str,
    csv_bytes: bytes,
    chart_png: bytes,
    template_dir: pathlib.Path,
) -> bytes:
    """Pack CSV, chart, and any existing template files into a .tar.gz archive."""

    def _add_bytes(tar: tarfile.TarFile, data: bytes, arcname: str) -> None:
        info = tarfile.TarInfo(name=arcname)
        info.size = len(data)
        tar.addfile(info, io.BytesIO(data))

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode='w:gz') as tar:
        _add_bytes(tar, csv_bytes, 'report.csv')
        _add_bytes(tar, chart_png, 'chart.png')
        for name in _ALLOWED_TEMPLATE_FILES:
            p = template_dir / name
            if p.is_file():
                tar.add(str(p), arcname=name)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# Response schemas
# ---------------------------------------------------------------------------


class RunReportResponse(BaseModel):
    storage_uri: str


class WebhookTestRequest(BaseModel):
    target_url: str
    sample_payload: dict | None = None


class WebhookTestResponse(BaseModel):
    status_code: int
    body: str


class ResolveRecipientsRequest(BaseModel):
    group_cn: str


class ResolveRecipientsResponse(BaseModel):
    emails: list[str]


class ImportReportResponse(BaseModel):
    import_id: str
    definitions_imported: int
    csv_files_registered: int


# ---------------------------------------------------------------------------
# Webhook test helper (synchronous — returns round-trip result to caller)
# ---------------------------------------------------------------------------


def _post_webhook_test(target_url: str, payload: dict) -> tuple[int, str]:
    resp = requests.post(target_url, json=payload, timeout=10, allow_redirects=True)
    body = resp.content[:2048].decode('utf-8', errors='replace')
    return resp.status_code, body


# ---------------------------------------------------------------------------
# LDAP group resolver (synchronous — runs in thread pool)
# ---------------------------------------------------------------------------


def _resolve_ldap_group(
    group_cn: str,
    host: str,
    port: int,
    use_tls: bool,
    validate_cert: int,
    ca_cert_file: str,
    ciphers: str,
    app_dn: str,
    app_password: str,
    search_base: str,
    mail_attr: str,
    username_attr: str,
) -> list[str]:
    """Return the *mail_attr* values for every member of an LDAP group.

    Handles ``member``/``uniqueMember`` (DN-valued) and ``memberUid``
    (UID-valued, posixGroup style) in a single pass.
    """
    tls = Tls(
        validate=validate_cert,
        version=PROTOCOL_TLS,
        ca_certs_file=ca_cert_file or None,
        ciphers=ciphers or 'ALL',
    )
    server = Server(host=host, port=port, get_info=LDAP_GET_INFO_NONE, use_ssl=use_tls, tls=tls)
    conn = Connection(
        server,
        app_dn,
        app_password,
        auto_bind='NONE',
        authentication='SIMPLE' if app_dn else 'ANONYMOUS',
    )
    if not conn.bind():
        raise RuntimeError('LDAP bind failed')

    found = conn.search(
        search_base=search_base,
        search_filter=f'(cn={escape_filter_chars(group_cn)})',
        attributes=['member', 'uniqueMember', 'memberUid'],
    )
    if not found or not conn.entries:
        raise ValueError(f'Group {group_cn!r} not found in LDAP directory')

    group = conn.entries[0]
    present = set(group.entry_attributes)

    member_dns: list[str] = []
    for attr in ('member', 'uniqueMember'):
        if attr in present:
            member_dns.extend(v for v in group[attr].values if v)

    member_uids: list[str] = []
    if 'memberUid' in present:
        member_uids.extend(v for v in group['memberUid'].values if v)

    emails: list[str] = []

    for dn in member_dns:
        ok = conn.search(
            search_base=dn,
            search_filter='(objectClass=*)',
            search_scope=BASE,
            attributes=[mail_attr],
        )
        if ok and conn.entries:
            try:
                mail = conn.entries[0][mail_attr].value
                if mail:
                    emails.append(str(mail).lower())
            except Exception:
                pass

    for uid in member_uids:
        ok = conn.search(
            search_base=search_base,
            search_filter=f'({username_attr}={escape_filter_chars(uid)})',
            attributes=[mail_attr],
        )
        if ok and conn.entries:
            try:
                mail = conn.entries[0][mail_attr].value
                if mail:
                    emails.append(str(mail).lower())
            except Exception:
                pass

    return emails


# ---------------------------------------------------------------------------
# Computed-column evaluation
# ---------------------------------------------------------------------------

# Formulas run inside eval() with no builtins except this safe set.
_SAFE_BUILTINS: dict = {
    'abs': abs, 'bool': bool, 'float': float, 'int': int,
    'len': len, 'max': max, 'min': min, 'round': round,
    'str': str, 'sum': sum,
}


def _eval_formula(formula: str, row: dict) -> Any:
    """Evaluate *formula* as a restricted Python expression with ``row`` in scope.

    ``compile(..., 'eval')`` enforces single-expression mode so statements
    (``import``, assignments, ``exec``) are rejected at parse time.
    ``__builtins__`` is replaced with *_SAFE_BUILTINS* so only the listed
    callables are reachable from within the formula.
    """
    code = compile(formula, '<formula>', 'eval')
    return eval(code, {'__builtins__': _SAFE_BUILTINS}, {'row': row})  # noqa: S307


def _apply_computed_columns(
    rows: list,
    col_names: list[str],
    computed_columns: list[dict],
) -> tuple[list[dict], list[str]]:
    """Convert *rows* to dicts and append any computed columns.

    Returns ``(row_dicts, extended_col_names)``.  Each column definition must
    have ``"name"`` and ``"formula"`` keys.  A formula that raises is stored
    as ``None`` for that row so a single bad value never aborts the export.
    """
    row_dicts = [dict(zip(col_names, row)) for row in rows]
    if not computed_columns:
        return row_dicts, list(col_names)

    extra_names = [c['name'] for c in computed_columns if c.get('name')]
    for row_dict in row_dicts:
        for col_def in computed_columns:
            name = col_def.get('name', '')
            formula = col_def.get('formula', '')
            if not name:
                continue
            if not formula:
                row_dict[name] = None
                continue
            try:
                row_dict[name] = _eval_formula(formula, row_dict)
            except Exception as exc:
                log.debug('computed column %r formula error: %s', name, exc)
                row_dict[name] = None

    return row_dicts, list(col_names) + extra_names


# ---------------------------------------------------------------------------
# Shared: fetch-and-run query helper
# ---------------------------------------------------------------------------


async def _execute_report_query(
    definition: ReportDefinition, db: AsyncSession
) -> tuple[list[str], list]:
    where_clause = (definition.where_clause or '').strip()
    if where_clause:
        sql = text(f'SELECT * FROM chat_message WHERE {where_clause}')
    else:
        sql = text('SELECT * FROM chat_message')
    try:
        result = await db.execute(sql)
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f'Query error: {exc}',
        )
    return list(result.keys()), result.fetchall()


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


@router.post('/webhook/test', response_model=WebhookTestResponse)
async def test_webhook(
    form: WebhookTestRequest,
    user=Depends(get_admin_user),
):
    try:
        status_code, body = await run_in_threadpool(
            _post_webhook_test, form.target_url, form.sample_payload or {}
        )
    except Exception as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f'Webhook request failed: {exc}',
        )
    return WebhookTestResponse(status_code=status_code, body=body)


@router.post('/import', response_model=ImportReportResponse)
async def import_reports(
    file: UploadFile,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    import_id = str(uuid.uuid4())
    dest = pathlib.Path('/var/lib/open-webui/reports/imports') / import_id

    raw = await file.read()
    try:
        await run_in_threadpool(_safe_extract_import, raw, dest)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))

    json_path = dest / 'report_definitions.json'
    if not json_path.is_file():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail='report_definitions.json not found in archive',
        )

    try:
        definitions_data = json.loads(json_path.read_text(encoding='utf-8'))
    except json.JSONDecodeError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f'report_definitions.json is not valid JSON: {exc}',
        )

    if not isinstance(definitions_data, list):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail='report_definitions.json must contain a JSON array',
        )

    definitions_imported = 0
    for raw_def in definitions_data:
        if not isinstance(raw_def, dict):
            continue
        try:
            form = ReportDefinitionModel(**raw_def)
        except Exception as exc:
            log.warning('Skipping invalid report definition %r: %s', raw_def.get('name'), exc)
            continue
        try:
            await ReportDefinitions.insert(user.id, form)
            definitions_imported += 1
        except Exception as exc:
            log.warning('Failed to insert report definition %r: %s', raw_def.get('name'), exc)

    csv_files_registered = 0
    csv_dir = dest / 'csv_outputs'
    if csv_dir.is_dir():
        for csv_path in sorted(csv_dir.glob('*.csv')):
            try:
                await ReportImportFiles.insert(
                    import_id=import_id,
                    filename=csv_path.name,
                    path=str(csv_path),
                )
                csv_files_registered += 1
            except Exception as exc:
                log.warning('Failed to register CSV %s: %s', csv_path.name, exc)

    return ImportReportResponse(
        import_id=import_id,
        definitions_imported=definitions_imported,
        csv_files_registered=csv_files_registered,
    )


@router.post('/{report_id}/run', response_model=RunReportResponse)
async def run_report(
    report_id: str,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    backend = (REPORTS_STORAGE_BACKEND or 's3').lower()
    if backend == 's3' and not S3_BUCKET_NAME:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail='S3 storage is not configured',
        )
    if backend == 'gcs' and not GCS_BUCKET_NAME:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail='GCS storage is not configured',
        )

    # Fetch saved definition
    fetch = await db.execute(
        select(ReportDefinition).where(ReportDefinition.id == report_id)
    )
    definition = fetch.scalar_one_or_none()
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Report not found')

    col_names, rows = await _execute_report_query(definition, db)

    # Apply computed columns, then serialize to CSV in-memory.
    row_dicts, csv_col_names = _apply_computed_columns(
        rows, col_names, definition.computed_columns or []
    )
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(csv_col_names)
    writer.writerows([row[c] for c in csv_col_names] for row in row_dicts)
    csv_bytes = buf.getvalue().encode('utf-8')

    try:
        storage_uri = await run_in_threadpool(_upload_report, definition.name, csv_bytes)
    except (RuntimeError, ValueError) as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=str(exc),
        )

    webhook_url = (definition.webhook_url or '').strip()
    if webhook_url:
        task = asyncio.create_task(
            _fire_webhook(webhook_url, report_id, definition.name, storage_uri, len(rows))
        )
        _background_tasks.add(task)
        task.add_done_callback(_background_tasks.discard)

    return RunReportResponse(storage_uri=storage_uri)


@router.post('/{report_id}/bundle/templates', status_code=status.HTTP_204_NO_CONTENT)
async def upload_bundle_templates(
    report_id: str,
    file: UploadFile,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    fetch = await db.execute(
        select(ReportDefinition).where(ReportDefinition.id == report_id)
    )
    if fetch.scalar_one_or_none() is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Report not found')

    raw = await file.read()
    dest = _TEMPLATES_BASE / report_id

    # Confirm dest is actually under _TEMPLATES_BASE (guards against a crafted report_id).
    try:
        dest.resolve().relative_to(_TEMPLATES_BASE.resolve())
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid report ID')

    try:
        await run_in_threadpool(_safe_extract_templates, raw, dest)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))


@router.post('/{report_id}/bundle')
async def create_bundle(
    report_id: str,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    fetch = await db.execute(
        select(ReportDefinition).where(ReportDefinition.id == report_id)
    )
    definition = fetch.scalar_one_or_none()
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Report not found')

    col_names, rows = await _execute_report_query(definition, db)

    # Serialize CSV
    csv_buf = io.StringIO()
    writer = csv.writer(csv_buf)
    writer.writerow(col_names)
    writer.writerows(rows)
    csv_bytes = csv_buf.getvalue().encode('utf-8')

    # Render chart and pack tarball — both are CPU-bound, run in thread pool.
    chart_png: bytes = await run_in_threadpool(_render_chart, rows, col_names)
    template_dir = _TEMPLATES_BASE / report_id
    tarball: bytes = await run_in_threadpool(
        _build_bundle, definition.name, csv_bytes, chart_png, template_dir
    )

    # Write to a temp file so FileResponse can stream it, then clean up.
    fd, tmp_path = tempfile.mkstemp(suffix='.tar.gz')
    try:
        os.write(fd, tarball)
    finally:
        os.close(fd)

    safe_name = re.sub(r'[^a-zA-Z0-9_\-]', '_', definition.name)
    return FileResponse(
        tmp_path,
        media_type='application/gzip',
        filename=f'{safe_name}_bundle.tar.gz',
        background=BackgroundTask(os.unlink, tmp_path),
    )


@router.get('/{report_id}/bundle/{filename}')
async def download_bundle(
    report_id: str,
    filename: str,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    fetch = await db.execute(
        select(ReportDefinition).where(ReportDefinition.id == report_id)
    )
    if fetch.scalar_one_or_none() is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Report not found')

    bundle_dir = _BUNDLES_BASE / report_id
    file_path = (bundle_dir / filename).resolve()

    # Reject any path that escapes the per-report directory (path traversal guard).
    try:
        file_path.relative_to(bundle_dir.resolve())
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid filename')

    if not file_path.is_file():
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Bundle not found')

    return FileResponse(file_path, media_type='application/gzip', filename=filename)


@router.post('/{report_id}/recipients/resolve', response_model=ResolveRecipientsResponse)
async def resolve_recipients(
    report_id: str,
    form: ResolveRecipientsRequest,
    request: Request,
    db: AsyncSession = Depends(get_async_session),
    user=Depends(get_admin_user),
):
    fetch = await db.execute(
        select(ReportDefinition).where(ReportDefinition.id == report_id)
    )
    if fetch.scalar_one_or_none() is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail='Report not found')

    # Read LDAP settings from app state so runtime config changes are respected.
    cfg = request.app.state.config
    validate_cert = CERT_REQUIRED if cfg.LDAP_VALIDATE_CERT else CERT_NONE

    try:
        emails: list[str] = await run_in_threadpool(
            _resolve_ldap_group,
            form.group_cn,
            cfg.LDAP_SERVER_HOST,
            cfg.LDAP_SERVER_PORT,
            cfg.LDAP_USE_TLS,
            validate_cert,
            cfg.LDAP_CA_CERT_FILE,
            cfg.LDAP_CIPHERS if cfg.LDAP_CIPHERS else 'ALL',
            cfg.LDAP_APP_DN,
            cfg.LDAP_APP_PASSWORD,
            cfg.LDAP_SEARCH_BASE,
            cfg.LDAP_ATTRIBUTE_FOR_MAIL,
            cfg.LDAP_ATTRIBUTE_FOR_USERNAME,
        )
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(exc))

    # Persist the resolved list on the report definition.
    await db.execute(
        update(ReportDefinition)
        .where(ReportDefinition.id == report_id)
        .values(recipients=emails)
    )
    await db.commit()

    return ResolveRecipientsResponse(emails=emails)
