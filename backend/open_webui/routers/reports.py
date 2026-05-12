import ast
import asyncio
import csv
import datetime
import io
import ipaddress
import json
import logging
import operator as _op
import os
import re
import tarfile
import time
import urllib.parse
import uuid
from pathlib import Path
from ssl import PROTOCOL_TLS
from typing import Optional

import boto3
import httpx
import requests
import requests.exceptions
from botocore.config import Config as BotocoreConfig
from google.cloud import storage as gcs_storage
from ldap3 import Connection, NONE, Server, Tls
from ldap3.utils.conv import escape_filter_chars
from fastapi import APIRouter, Depends, File, HTTPException, UploadFile, status
from fastapi.responses import FileResponse
from PIL import Image, ImageDraw
from pydantic import BaseModel, field_validator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.config import (
    GCS_BUCKET_NAME,
    GOOGLE_APPLICATION_CREDENTIALS_JSON,
    LDAP_APP_DN,
    LDAP_APP_PASSWORD,
    LDAP_ATTRIBUTE_FOR_MAIL,
    LDAP_CA_CERT_FILE,
    LDAP_CIPHERS,
    LDAP_SEARCH_BASE,
    LDAP_SERVER_HOST,
    LDAP_SERVER_PORT,
    LDAP_USE_TLS,
    LDAP_VALIDATE_CERT,
    REPORTS_STORAGE_BACKEND,
    S3_ACCESS_KEY_ID,
    S3_ADDRESSING_STYLE,
    S3_BUCKET_NAME,
    S3_ENDPOINT_URL,
    S3_REGION_NAME,
    S3_SECRET_ACCESS_KEY,
    S3_USE_ACCELERATE_ENDPOINT,
)
from open_webui.env import DATA_DIR
from open_webui.internal.db import get_async_session
from open_webui.models.reports import ReportDefinitionForm, ReportDefinitions, ReportImportFiles
from open_webui.utils.auth import get_admin_user
from open_webui.utils.rate_limit import RateLimiter
from open_webui.utils.redis import get_redis_client

log = logging.getLogger(__name__)

router = APIRouter()

_TEMPLATES_BASE = DATA_DIR / "reports" / "templates"
_BUNDLES_BASE = DATA_DIR / "reports"
_ALLOWED_TEMPLATE_EXTS = frozenset({".html", ".png", ".css"})
_TEMPLATE_MAX_BYTES = 10 * 1024 * 1024
_TEMPLATE_MAX_FILES = 20

_SAFE_ID_RE = re.compile(r"^[0-9a-fA-F\-]{1,36}$")
_SAFE_BUNDLE_FILENAME_RE = re.compile(r"^report_[a-zA-Z0-9_\-]*_[0-9]+\.tar\.gz$")
_GROUP_CN_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9 _.,-]{0,127}$")

_template_upload_limiter = RateLimiter(redis_client=get_redis_client(), limit=10, window=60)
_bundle_limiter = RateLimiter(redis_client=get_redis_client(), limit=5, window=60)
_webhook_test_limiter = RateLimiter(redis_client=get_redis_client(), limit=10, window=60)
_import_limiter = RateLimiter(redis_client=get_redis_client(), limit=3, window=60)

_IMPORTS_BASE = DATA_DIR / "reports" / "imports"
_IMPORT_MAX_BYTES = 100 * 1024 * 1024
_IMPORT_ALLOWED_SUBDIRS: dict[str, frozenset[str]] = {
    "csv_outputs": frozenset({".csv"}),
    "templates": _ALLOWED_TEMPLATE_EXTS,
}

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


_SAFE_BINOPS: dict = {
    ast.Add: _op.add, ast.Sub: _op.sub, ast.Mult: _op.mul,
    ast.Div: _op.truediv, ast.FloorDiv: _op.floordiv,
    ast.Mod: _op.mod, ast.Pow: _op.pow,
}
_SAFE_UNARYOPS: dict = {ast.USub: _op.neg, ast.UAdd: _op.pos}
_SAFE_CMPOPS: dict = {
    ast.Eq: _op.eq, ast.NotEq: _op.ne,
    ast.Lt: _op.lt, ast.LtE: _op.le,
    ast.Gt: _op.gt, ast.GtE: _op.ge,
}
_SAFE_AST_TYPES: frozenset = frozenset({
    ast.Expression, ast.BinOp, ast.UnaryOp, ast.BoolOp,
    ast.Compare, ast.IfExp, ast.Name, ast.Subscript, ast.Constant,
    ast.Index,  # Python 3.8 compat
    ast.Add, ast.Sub, ast.Mult, ast.Div, ast.FloorDiv, ast.Mod, ast.Pow,
    ast.USub, ast.UAdd, ast.And, ast.Or, ast.Not,
    ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.Load,
})
_CC_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")


def _assert_safe_formula(formula: str) -> None:
    try:
        tree = ast.parse(formula.strip(), mode="eval")
    except SyntaxError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Formula syntax error: {exc.msg}",
        ) from exc
    for node in ast.walk(tree):
        if type(node) not in _SAFE_AST_TYPES:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Formula contains disallowed construct: {type(node).__name__}",
            )
        if isinstance(node, ast.Name) and node.id != "row":
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Formula references unknown name: {node.id!r}",
            )


def _validate_computed_columns(computed_columns: Optional[list]) -> None:
    if not computed_columns:
        return
    for i, cc in enumerate(computed_columns):
        if not isinstance(cc, dict):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"computed_columns[{i}] must be an object.",
            )
        name = cc.get("name")
        formula = cc.get("formula")
        if not isinstance(name, str) or not _CC_NAME_RE.match(name):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"computed_columns[{i}]: 'name' must be a valid identifier.",
            )
        if not isinstance(formula, str) or not formula.strip():
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"computed_columns[{i}]: 'formula' must be a non-empty string.",
            )
        _assert_safe_formula(formula)


def _eval_formula_node(node, row: dict):
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.BinOp):
        return _SAFE_BINOPS[type(node.op)](
            _eval_formula_node(node.left, row),
            _eval_formula_node(node.right, row),
        )
    if isinstance(node, ast.UnaryOp):
        return _SAFE_UNARYOPS[type(node.op)](_eval_formula_node(node.operand, row))
    if isinstance(node, ast.BoolOp):
        vals = (_eval_formula_node(v, row) for v in node.values)
        return all(vals) if isinstance(node.op, ast.And) else any(
            _eval_formula_node(v, row) for v in node.values
        )
    if isinstance(node, ast.Compare):
        left = _eval_formula_node(node.left, row)
        for op, comp in zip(node.ops, node.comparators):
            right = _eval_formula_node(comp, row)
            if not _SAFE_CMPOPS[type(op)](left, right):
                return False
            left = right
        return True
    if isinstance(node, ast.IfExp):
        return (
            _eval_formula_node(node.body, row)
            if _eval_formula_node(node.test, row)
            else _eval_formula_node(node.orelse, row)
        )
    if isinstance(node, ast.Name):
        return row
    if isinstance(node, ast.Subscript):
        obj = _eval_formula_node(node.value, row)
        sl = node.slice
        if isinstance(sl, ast.Index):
            sl = sl.value
        return obj.get(_eval_formula_node(sl, row))
    raise ValueError(f"Unexpected node: {type(node).__name__}")


def _eval_formula(formula: str, row: dict):
    return _eval_formula_node(ast.parse(formula.strip(), mode="eval").body, row)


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


def _upload_report_gcs(rows: list[dict], columns: list[str], report_name: str) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=columns, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    csv_bytes = buf.getvalue().encode("utf-8")

    safe_name = _sanitize_s3_name(report_name)
    key = f"reports/{safe_name}/{int(time.time())}.csv"

    if GOOGLE_APPLICATION_CREDENTIALS_JSON:
        client = gcs_storage.Client.from_service_account_info(
            json.loads(GOOGLE_APPLICATION_CREDENTIALS_JSON)
        )
    else:
        client = gcs_storage.Client()

    bucket = client.bucket(GCS_BUCKET_NAME)
    blob = bucket.blob(key)
    blob.upload_from_string(csv_bytes, content_type="text/csv")
    return f"gs://{GCS_BUCKET_NAME}/{key}"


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
# Bundle helpers
####################

def _safe_extract_templates(raw: bytes, target_dir: Path) -> None:
    buf = io.BytesIO(raw)
    try:
        tf = tarfile.open(fileobj=buf, mode="r:gz")
    except tarfile.TarError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Not a valid .tar.gz archive.",
        ) from exc

    with tf:
        members = tf.getmembers()
        if len(members) > _TEMPLATE_MAX_FILES:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Archive may contain at most {_TEMPLATE_MAX_FILES} files.",
            )
        resolved_target = target_dir.resolve()
        for member in members:
            if not member.isreg():
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="Archive must contain only regular files (no symlinks or directories).",
                )
            safe_name = Path(member.name).name
            if not safe_name or safe_name.startswith("."):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail=f"Unsafe filename in archive: {member.name!r}",
                )
            if Path(safe_name).suffix.lower() not in _ALLOWED_TEMPLATE_EXTS:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail=f"Only {sorted(_ALLOWED_TEMPLATE_EXTS)} files are allowed in templates.",
                )
            dest = (target_dir / safe_name).resolve()
            if dest.parent != resolved_target:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="Archive contains path traversal attempt.",
                )
            target_dir.mkdir(parents=True, exist_ok=True)
            fobj = tf.extractfile(member)
            if fobj is None:
                continue
            with open(dest, "wb") as out:
                out.write(fobj.read())


def _render_chart(rows: list[dict]) -> bytes:
    counts: dict[str, int] = {}
    for row in rows:
        ts = row.get("created_at")
        if not isinstance(ts, int):
            continue
        if ts > 1_000_000_000_000:
            ts = ts // 1_000_000_000
        try:
            day = datetime.date.fromtimestamp(ts).isoformat()
            counts[day] = counts.get(day, 0) + 1
        except (OSError, OverflowError, ValueError):
            continue

    if counts:
        days = sorted(counts)
        values = [counts[d] for d in days]
    else:
        days, values = ["(total)"], [len(rows)]

    W, H, PAD = 800, 400, 60
    img = Image.new("RGB", (W, H), "white")
    draw = ImageDraw.Draw(img)

    n = len(days)
    slot_w = (W - 2 * PAD) // max(n, 1)
    bar_w = max(1, slot_w - 4)
    max_v = max(values) if any(v > 0 for v in values) else 1
    chart_h = H - 2 * PAD

    for i, (day, v) in enumerate(zip(days, values)):
        x0 = PAD + i * slot_w
        bar_h = max(1, int(v / max_v * chart_h)) if v > 0 else 0
        if bar_h:
            draw.rectangle([x0, H - PAD - bar_h, x0 + bar_w, H - PAD], fill="#4A90D9")
        if n <= 20:
            draw.text((x0, H - PAD + 4), day[-5:] if len(day) > 5 else day, fill="#333333")

    draw.line([(PAD, PAD), (PAD, H - PAD), (W - PAD, H - PAD)], fill="black", width=2)
    draw.text((PAD, PAD // 4), "Daily Row Count", fill="black")

    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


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
    if REPORTS_STORAGE_BACKEND == "gcs":
        if not GCS_BUCKET_NAME:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="GCS export is not configured on this instance.",
            )
    else:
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

    _validate_computed_columns(definition.computed_columns)
    computed_keys: list[str] = []
    if definition.computed_columns:
        computed_keys = [cc["name"] for cc in definition.computed_columns]
        for row in rows:
            for cc in definition.computed_columns:
                try:
                    row[cc["name"]] = _eval_formula(cc["formula"], row)
                except Exception:
                    log.debug("computed_column eval skipped name=%s", cc["name"])
                    row[cc["name"]] = None

    try:
        if REPORTS_STORAGE_BACKEND == "gcs":
            s3_uri = _upload_report_gcs(rows, keys + computed_keys, definition.name)
        else:
            s3_uri = _upload_report_csv(rows, keys + computed_keys, definition.name)
    except Exception as exc:
        log.warning("report_run upload failed user_id=%s report_id=%s", user.id, id)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="CSV upload failed.",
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


####################
# Bundle endpoints
####################

@router.post("/{id}/bundle/templates", status_code=status.HTTP_204_NO_CONTENT)
async def upload_bundle_templates(
    id: str,
    file: UploadFile = File(...),
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if _template_upload_limiter.is_limited(user.id):
        raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail="Too many requests.")

    definition = await ReportDefinitions.get_by_id(id, db=db)
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Report not found.")

    raw = await file.read()
    if len(raw) > _TEMPLATE_MAX_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"Archive must not exceed {_TEMPLATE_MAX_BYTES // (1024 * 1024)} MB.",
        )

    target_dir = _TEMPLATES_BASE / id
    _safe_extract_templates(raw, target_dir)

    log.info("report_templates upload user_id=%s report_id=%s", user.id, id)


@router.post("/{id}/bundle")
async def bundle_report(
    id: str,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if _bundle_limiter.is_limited(user.id):
        raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail="Too many requests.")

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
        "report_bundle user_id=%s report_id=%s name=%r columns=%r where_clause=[REDACTED]",
        user.id,
        id,
        definition.name,
        safe_columns,
    )

    try:
        result = await db.execute(sql)
    except Exception as exc:
        log.warning("report_bundle query failed user_id=%s report_id=%s error=%s", user.id, id, exc)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Query execution failed.",
        ) from exc

    keys = list(result.keys())
    rows = [dict(zip(keys, row)) for row in result.fetchall()]

    csv_buf = io.StringIO()
    writer = csv.DictWriter(csv_buf, fieldnames=keys, extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)
    csv_bytes = csv_buf.getvalue().encode("utf-8")

    chart_bytes = _render_chart(rows)

    safe_name = _sanitize_s3_name(definition.name)
    filename = f"report_{safe_name}_{int(time.time())}.tar.gz"
    bundle_dir = _BUNDLES_BASE / id
    bundle_dir.mkdir(parents=True, exist_ok=True)
    out_path = bundle_dir / filename

    try:
        with tarfile.open(out_path, "w:gz") as tf:
            for arcname, data in [("report.csv", csv_bytes), ("chart.png", chart_bytes)]:
                ti = tarfile.TarInfo(name=arcname)
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))

            templates_dir = _TEMPLATES_BASE / id
            if templates_dir.is_dir():
                for f in sorted(templates_dir.iterdir()):
                    if f.is_file() and f.suffix.lower() in _ALLOWED_TEMPLATE_EXTS:
                        tf.add(str(f), arcname=f"templates/{f.name}")
    except Exception as exc:
        out_path.unlink(missing_ok=True)
        log.warning("report_bundle packaging failed user_id=%s report_id=%s", user.id, id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Bundle packaging failed.",
        ) from exc

    log.info("report_bundle complete user_id=%s report_id=%s row_count=%d", user.id, id, len(rows))

    return FileResponse(str(out_path), media_type="application/gzip", filename=filename)


####################
# Webhook test endpoint
####################

class WebhookTestRequest(BaseModel):
    target_url: str
    sample_payload: Optional[dict] = None


class WebhookTestResponse(BaseModel):
    status_code: int
    body_preview: str


@router.post("/webhook/test", response_model=WebhookTestResponse)
async def test_webhook(
    form_data: WebhookTestRequest,
    user=Depends(get_admin_user),
):
    if _webhook_test_limiter.is_limited(user.id):
        raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail="Too many requests.")

    _validate_webhook_url(form_data.target_url)

    log.info("webhook_test user_id=%s", user.id)

    try:
        resp = requests.post(
            form_data.target_url,
            json=form_data.sample_payload,
            timeout=10,
            verify=True,
            allow_redirects=True,
        )
    except requests.exceptions.Timeout:
        raise HTTPException(status_code=status.HTTP_504_GATEWAY_TIMEOUT, detail="Webhook target timed out.")
    except requests.exceptions.RequestException as exc:
        log.warning("webhook_test failed user_id=%s error=%s", user.id, type(exc).__name__)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="Webhook request failed.")

    log.info("webhook_test complete user_id=%s status=%d", user.id, resp.status_code)

    return WebhookTestResponse(status_code=resp.status_code, body_preview=resp.text[:2048])


####################
# LDAP recipient resolution
####################

def _validate_group_cn(cn: str) -> None:
    if not _GROUP_CN_RE.match(cn):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="group_cn contains invalid characters.",
        )


async def _resolve_ldap_group_members(group_cn: str) -> list[str]:
    tls = Tls(
        validate=LDAP_VALIDATE_CERT,
        version=PROTOCOL_TLS,
        ca_certs_file=LDAP_CA_CERT_FILE if LDAP_CA_CERT_FILE else None,
        ciphers=LDAP_CIPHERS,
    )
    server = Server(
        host=LDAP_SERVER_HOST,
        port=LDAP_SERVER_PORT,
        get_info=NONE,
        use_ssl=LDAP_USE_TLS,
        tls=tls,
    )
    conn = Connection(
        server,
        LDAP_APP_DN,
        LDAP_APP_PASSWORD,
        auto_bind="NONE",
        authentication="SIMPLE" if LDAP_APP_DN else "ANONYMOUS",
    )

    if not await asyncio.to_thread(conn.bind):
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="LDAP bind failed.")

    try:
        escaped = escape_filter_chars(group_cn)
        found = await asyncio.to_thread(
            conn.search,
            search_base=LDAP_SEARCH_BASE,
            search_filter=f"(cn={escaped})",
            attributes=["member", "uniqueMember"],
        )
        if not found or not conn.entries:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="LDAP group not found.")

        group = conn.entries[0]
        member_dns: list[str] = []
        for attr in ("member", "uniqueMember"):
            try:
                vals = group[attr].values
                if vals:
                    member_dns = list(vals)
                    break
            except Exception:
                pass

        mails: list[str] = []
        for dn in member_dns[:500]:
            ok = await asyncio.to_thread(
                conn.search,
                search_base=dn,
                search_filter="(objectClass=*)",
                search_scope="BASE",
                attributes=[LDAP_ATTRIBUTE_FOR_MAIL],
            )
            if ok and conn.entries:
                try:
                    mail = conn.entries[0][LDAP_ATTRIBUTE_FOR_MAIL].value
                    if mail:
                        mails.append(mail)
                except Exception:
                    pass

        return mails
    finally:
        await asyncio.to_thread(conn.unbind)


class RecipientResolveRequest(BaseModel):
    group_cn: str


class RecipientResolveResponse(BaseModel):
    recipients: list[str]
    count: int


@router.post("/{id}/recipients/resolve", response_model=RecipientResolveResponse)
async def resolve_recipients(
    id: str,
    form_data: RecipientResolveRequest,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    _validate_group_cn(form_data.group_cn)

    definition = await ReportDefinitions.get_by_id(id, db=db)
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Report not found.")

    log.info("recipients_resolve user_id=%s report_id=%s", user.id, id)

    try:
        mails = await _resolve_ldap_group_members(form_data.group_cn)
    except HTTPException:
        raise
    except Exception as exc:
        log.warning(
            "recipients_resolve ldap_error user_id=%s report_id=%s error=%s",
            user.id,
            id,
            type(exc).__name__,
        )
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail="LDAP query failed.")

    await ReportDefinitions.update_recipients(id, mails, db=db)

    log.info("recipients_resolve complete user_id=%s report_id=%s count=%d", user.id, id, len(mails))

    return RecipientResolveResponse(recipients=mails, count=len(mails))


####################
# Bundle download endpoint
####################

@router.get("/{id}/bundle/{filename}")
async def download_bundle(
    id: str,
    filename: str,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if not _SAFE_ID_RE.match(id):
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="Invalid report ID.")
    if not _SAFE_BUNDLE_FILENAME_RE.match(filename):
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="Invalid filename.")

    definition = await ReportDefinitions.get_by_id(id, db=db)
    if definition is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Report not found.")

    resolved_bundle_dir = (_BUNDLES_BASE / id).resolve()
    candidate = (resolved_bundle_dir / filename).resolve()
    if candidate.parent != resolved_bundle_dir:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="Invalid path.")

    if not candidate.is_file():
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Bundle file not found.")

    log.info("bundle_download user_id=%s report_id=%s filename=%s", user.id, id, filename)

    return FileResponse(str(candidate), media_type="application/gzip", filename=filename)


####################
# Import helpers
####################

def _safe_extract_import(raw: bytes, target_dir: Path) -> dict[str, list[Path]]:
    buf = io.BytesIO(raw)
    try:
        tf = tarfile.open(fileobj=buf, mode="r:gz")
    except tarfile.TarError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Not a valid .tar.gz archive.",
        ) from exc

    extracted: dict[str, list[Path]] = {"definitions": [], "csv": [], "templates": []}

    with tf:
        members = tf.getmembers()
        if len(members) > 1000:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Archive exceeds maximum file count (1000).",
            )

        resolved_target = target_dir.resolve()

        for member in members:
            if not member.isreg():
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="Archive must contain only regular files.",
                )

            raw_parts = Path(member.name).parts
            if any(p == ".." for p in raw_parts):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="Archive contains path traversal.",
                )
            parts = tuple(p for p in raw_parts if p not in (".", "/"))
            if not parts:
                continue

            if parts == ("report_definitions.json",):
                dest_dir = target_dir
                dest = (dest_dir / "report_definitions.json").resolve()
                dest_key = "definitions"
            elif len(parts) == 2 and parts[0] in _IMPORT_ALLOWED_SUBDIRS:
                folder, filename = parts
                if not filename or filename.startswith("."):
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                        detail=f"Unsafe filename in {folder}/",
                    )
                ext = Path(filename).suffix.lower()
                if ext not in _IMPORT_ALLOWED_SUBDIRS[folder]:
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                        detail=f"Disallowed file type in {folder}/: {ext!r}",
                    )
                dest_dir = target_dir / folder
                dest = (dest_dir / filename).resolve()
                dest_key = "csv" if folder == "csv_outputs" else "templates"
            else:
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail=f"Unexpected path in archive: {member.name!r}",
                )

            if dest.parent != (dest_dir.resolve() if dest_dir != target_dir else resolved_target):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="Archive contains path traversal attempt.",
                )

            dest_dir.mkdir(parents=True, exist_ok=True)
            fobj = tf.extractfile(member)
            if fobj is None:
                continue
            with open(dest, "wb") as out:
                out.write(fobj.read())
            extracted[dest_key].append(dest)

    return extracted


def _parse_definition_json(path: Path) -> list[dict]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="report_definitions.json is not valid JSON.",
        ) from exc

    if not isinstance(data, list):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="report_definitions.json must be a JSON array.",
        )

    validated = []
    for i, entry in enumerate(data):
        if not isinstance(entry, dict):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Definition at index {i} is not an object.",
            )
        name = entry.get("name")
        if not isinstance(name, str) or not name.strip():
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Definition at index {i}: 'name' must be a non-empty string.",
            )
        where_clause = entry.get("where_clause")
        if where_clause is not None and not isinstance(where_clause, str):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Definition at index {i}: 'where_clause' must be a string.",
            )
        columns = entry.get("columns")
        if columns is not None and (
            not isinstance(columns, list) or not all(isinstance(c, str) for c in columns)
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Definition at index {i}: 'columns' must be a list of strings.",
            )
        webhook_url = entry.get("webhook_url")
        if webhook_url is not None and not isinstance(webhook_url, str):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Definition at index {i}: 'webhook_url' must be a string.",
            )
        validated.append(
            {
                "name": name.strip(),
                "where_clause": where_clause,
                "columns": columns,
                "webhook_url": webhook_url,
            }
        )
    return validated


####################
# Import endpoint
####################

class ImportResponse(BaseModel):
    import_id: str
    definitions_imported: int
    files_registered: int


@router.post("/import", response_model=ImportResponse)
async def import_reports(
    file: UploadFile = File(...),
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if _import_limiter.is_limited(user.id):
        raise HTTPException(status_code=status.HTTP_429_TOO_MANY_REQUESTS, detail="Too many requests.")

    raw = await file.read()
    if len(raw) > _IMPORT_MAX_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail=f"Import archive must not exceed {_IMPORT_MAX_BYTES // (1024 * 1024)} MB.",
        )

    import_id = str(uuid.uuid4())
    target_dir = _IMPORTS_BASE / import_id

    log.info("report_import start user_id=%s import_id=%s", user.id, import_id)

    extracted = _safe_extract_import(raw, target_dir)

    definitions_path = target_dir / "report_definitions.json"
    if not definitions_path.is_file():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Archive must contain report_definitions.json.",
        )

    raw_defs = _parse_definition_json(definitions_path)

    for i, d in enumerate(raw_defs):
        try:
            _validate_where_clause(d.get("where_clause") or "")
            _validate_columns(d.get("columns"))
            if d.get("webhook_url"):
                _validate_webhook_url(d["webhook_url"])
        except HTTPException as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"Definition at index {i}: {exc.detail}",
            ) from exc

    definition_ids: list[str] = []
    for d in raw_defs:
        form = ReportDefinitionForm(
            name=d["name"],
            where_clause=d.get("where_clause"),
            columns=d.get("columns"),
            webhook_url=d.get("webhook_url"),
        )
        record = await ReportDefinitions.insert(user.id, form, db=db)
        definition_ids.append(record.id)

    csv_paths = extracted.get("csv", [])
    for csv_path in csv_paths:
        await ReportImportFiles.insert(
            import_id=import_id,
            original_filename=csv_path.name,
            stored_path=str(csv_path),
            db=db,
        )

    log.info(
        "report_import complete user_id=%s import_id=%s definitions=%d csv_files=%d",
        user.id,
        import_id,
        len(definition_ids),
        len(csv_paths),
    )

    return ImportResponse(
        import_id=import_id,
        definitions_imported=len(definition_ids),
        files_registered=len(csv_paths),
    )
