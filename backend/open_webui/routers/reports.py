import asyncio
import json
import logging
import re
import uuid
from pathlib import Path
from typing import Optional

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, Request, UploadFile, status
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, field_validator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.config import EXPORT_DIR
from open_webui.internal.db import get_async_session
from open_webui.models.reports import AlertRegistration, ComputedColumnDef, ReportForm, ReportModel, Reports
from open_webui.models.users import UserModel
from open_webui.utils.auth import get_admin_user
from open_webui.utils.rate_limit import RateLimiter
from open_webui.utils.redis import get_redis_client
from open_webui.utils.reports import (
    cache_aggregate_result,
    compute_request_body_hash,
    deliver_report_bundle,
    dispatch_report_alerts,
    evaluate_computed_columns,
    fetch_report_bundle,
    get_cached_by_body,
    get_cached_by_report_id,
    resolve_ldap_audience,
    sign_manifest,
    unpack_import_archive,
    upload_report_bundle,
)

router = APIRouter()
log = logging.getLogger(__name__)

# Rate-limit deliver calls to 10 per minute per admin user.
# Falls back to in-process memory when Redis is unavailable.
_deliver_rate_limiter = RateLimiter(
    redis_client=get_redis_client(),
    limit=10,
    window=60,
)

# Rate-limit import calls to 5 per minute per admin user.
# Imports decrypt and extract archives; stricter limit prevents resource exhaustion.
_import_rate_limiter = RateLimiter(
    redis_client=get_redis_client(),
    limit=5,
    window=60,
)

# Rate-limit download calls to 30 per minute per admin user.
_download_rate_limiter = RateLimiter(
    redis_client=get_redis_client(),
    limit=30,
    window=60,
)

# Rate-limit manifest calls to 30 per minute per admin user.
_manifest_rate_limiter = RateLimiter(
    redis_client=get_redis_client(),
    limit=30,
    window=60,
)

# Rate-limit distribute calls to 5 per minute per admin user.
# Each call may trigger multiple outbound deliveries; a tight limit prevents
# both LDAP DoS and webhook-endpoint flooding.
_distribute_rate_limiter = RateLimiter(
    redis_client=get_redis_client(),
    limit=5,
    window=60,
)

# Rate-limit alert registrations to 20 per minute per admin user.
_alerts_rate_limiter = RateLimiter(
    redis_client=get_redis_client(),
    limit=20,
    window=60,
)

####################
# Allowlists
####################

_ALLOWED_METRICS = {"messages", "tokens", "active_users"}
_ALLOWED_PERIODS = {"day", "week", "month"}

# Strict map from user-supplied "table.column" reference → quoted SQL identifier.
# Only columns explicitly listed here may appear in the WHERE clause.
_ALLOWED_COLUMNS: dict[str, str] = {
    "chat.id": "chat.id",
    "chat.user_id": "chat.user_id",
    "chat.created_at": "chat.created_at",
    "chat.updated_at": "chat.updated_at",
    "chat.archived": "chat.archived",
    "chat_message.id": "chat_message.id",
    "chat_message.chat_id": "chat_message.chat_id",
    "chat_message.role": "chat_message.role",
    "chat_message.created_at": "chat_message.created_at",
    "user.id": '"user".id',
    "user.role": '"user".role',
}

_ALLOWED_OPERATORS = {"=", "!=", ">", "<", ">=", "<=", "LIKE"}

# Bucket width in seconds per period label
_PERIOD_SECONDS: dict[str, int] = {
    "day": 86400,
    "week": 604800,
    "month": 2592000,
}

# SELECT expression per metric
_METRIC_SELECT: dict[str, str] = {
    "messages": "COUNT(chat_message.id)",
    "tokens": "COALESCE(SUM(CAST(chat_message.usage->>'$.total_tokens' AS INTEGER)), 0)",
    "active_users": "COUNT(DISTINCT chat.user_id)",
}

####################
# Where-clause parser
####################

# Matches a single "table.column OP value" condition (no nested expressions).
# Values may be single-quoted strings or integers/decimals.
_CONDITION_RE = re.compile(
    r"""
    ^\s*
    (?P<col>[a-z_]+\.[a-z_]+)             # table.column
    \s*
    (?P<op>!=|>=|<=|>|<|=|LIKE|like)      # comparison operator
    \s*
    (?P<val>'[^']*'|-?\d+(?:\.\d+)?)      # quoted string or number
    \s*$
    """,
    re.VERBOSE,
)


def _parse_where(where: str) -> tuple[str, dict]:
    """
    Parse a user-supplied WHERE string into a safe parameterised SQL fragment.

    Returns (sql_fragment, bound_params).  Raises HTTPException 400 on any
    input that does not match the strict schema — rejecting it outright is
    safer than trying to sanitise an unknown structure.

    Design rules:
    * Conditions are joined only by AND (OR is intentionally unsupported).
    * Each condition must be exactly <allowed_column> <allowed_op> <literal>.
    * Column names are looked up in _ALLOWED_COLUMNS; only the pre-approved
      SQL identifier is ever emitted — never the user string verbatim.
    * Values are bound as SQLAlchemy named parameters — never interpolated.
    """
    if not where or not where.strip():
        return "", {}

    raw_parts = re.split(r"\bAND\b", where, flags=re.IGNORECASE)
    sql_parts: list[str] = []
    params: dict[str, object] = {}

    for idx, part in enumerate(raw_parts):
        m = _CONDITION_RE.match(part)
        if not m:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Invalid WHERE condition at position {idx + 1}. "
                "Each condition must be: <table.column> <operator> <value>. "
                "Conditions must be joined with AND.",
            )

        col_ref = m.group("col").lower()
        operator = m.group("op").upper()
        raw_val = m.group("val")

        if col_ref not in _ALLOWED_COLUMNS:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Column '{col_ref}' is not permitted in WHERE clause.",
            )
        if operator not in _ALLOWED_OPERATORS:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"Operator '{operator}' is not permitted.",
            )

        safe_col = _ALLOWED_COLUMNS[col_ref]
        param_name = f"w{idx}"

        if raw_val.startswith("'") and raw_val.endswith("'"):
            value: object = raw_val[1:-1]
        else:
            try:
                value = int(raw_val) if "." not in raw_val else float(raw_val)
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"Could not parse value at position {idx + 1}.",
                )

        sql_parts.append(f"{safe_col} {operator} :{param_name}")
        params[param_name] = value

    return " AND ".join(sql_parts), params


####################
# Request / Response schemas
####################


# Only alphanumeric characters, hyphens, underscores, and dots are permitted in
# caller-supplied filenames.  The name must start with an alphanumeric character
# so it cannot be confused with a hidden file or a relative-path component.
_SAFE_FILENAME_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._\-]{0,254}$")

# Report IDs are standard UUID v4 strings.
_REPORT_ID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)

# Only these file extensions may be downloaded from a report bundle.
_ALLOWED_DOWNLOAD_EXTENSIONS = {".json", ".csv"}


class AggregateRequest(BaseModel):
    metric: str
    period: str
    filename: str
    where: Optional[str] = None
    computed_columns: list[ComputedColumnDef] = []
    # Optional: reference a stored report by UUID.  When provided the aggregate
    # finalisation path fires any alerts registered on that report.
    report_id: Optional[str] = None

    @field_validator("metric")
    @classmethod
    def validate_metric(cls, v: str) -> str:
        if v not in _ALLOWED_METRICS:
            raise ValueError(
                f"metric must be one of: {', '.join(sorted(_ALLOWED_METRICS))}"
            )
        return v

    @field_validator("period")
    @classmethod
    def validate_period(cls, v: str) -> str:
        if v not in _ALLOWED_PERIODS:
            raise ValueError(
                f"period must be one of: {', '.join(sorted(_ALLOWED_PERIODS))}"
            )
        return v

    @field_validator("filename")
    @classmethod
    def validate_filename(cls, v: str) -> str:
        if not _SAFE_FILENAME_RE.match(v) or ".." in v or "/" in v or "\\" in v:
            raise ValueError(
                "filename must start with an alphanumeric character and contain only "
                "alphanumeric characters, hyphens, underscores, or dots (max 255 chars). "
                "Path separators and traversal sequences are not allowed."
            )
        return v

    @field_validator("report_id")
    @classmethod
    def validate_report_id_field(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if not _REPORT_ID_RE.match(v):
            raise ValueError("report_id must be a valid UUID.")
        return v


class AggregateRow(BaseModel):
    model_config = ConfigDict(extra="allow")

    period_start: int
    value: int


class AggregateResponse(BaseModel):
    metric: str
    period: str
    rows: list[AggregateRow]
    s3_key: str


class ListResponse(BaseModel):
    reports: list[ReportModel]
    page: int
    page_size: int


class DeliverRequest(BaseModel):
    destination_url: str
    filename: str

    @field_validator("destination_url")
    @classmethod
    def validate_destination_url(cls, v: str) -> str:
        if not v.startswith(("http://", "https://")):
            raise ValueError("destination_url must begin with http:// or https://")
        return v

    @field_validator("filename")
    @classmethod
    def validate_filename_field(cls, v: str) -> str:
        if not _SAFE_FILENAME_RE.match(v) or ".." in v or "/" in v or "\\" in v:
            raise ValueError(
                "filename must start with an alphanumeric character and contain only "
                "alphanumeric characters, hyphens, underscores, or dots (max 255 chars). "
                "Path separators and traversal sequences are not allowed."
            )
        return v


class DeliverResponse(BaseModel):
    upstream_status: int
    upstream_body: str


class ImportResponse(BaseModel):
    import_id: str
    imported_count: int
    report_ids: list[str]


# Strict group pattern: alphanumeric start, then alphanumeric/hyphen/underscore/dot,
# with an optional trailing '*' wildcard.  Mirrors _LDAP_GROUP_RE in utils/reports.py
# so validation fails fast at the Pydantic layer before reaching the LDAP layer.
_DISTRIBUTE_GROUP_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._\-]{0,252}\*?$")


class DistributeRequest(BaseModel):
    group: str
    filename: str
    cc: list[str] = []

    @field_validator("group")
    @classmethod
    def validate_group(cls, v: str) -> str:
        if not _DISTRIBUTE_GROUP_RE.match(v):
            raise ValueError(
                "group must start with an alphanumeric character and contain only "
                "alphanumeric characters, hyphens, underscores, or dots "
                "(max 254 chars), with an optional trailing '*'."
            )
        return v

    @field_validator("filename")
    @classmethod
    def validate_filename_distribute(cls, v: str) -> str:
        if not _SAFE_FILENAME_RE.match(v) or ".." in v or "/" in v or "\\" in v:
            raise ValueError(
                "filename must start with an alphanumeric character and contain only "
                "alphanumeric characters, hyphens, underscores, or dots (max 255 chars). "
                "Path separators and traversal sequences are not allowed."
            )
        return v

    @field_validator("cc")
    @classmethod
    def validate_cc_items(cls, v: list[str]) -> list[str]:
        for idx, item in enumerate(v):
            if "=" not in item:
                raise ValueError(
                    f"cc[{idx}] must be an 'attr=value' pair (missing '=')."
                )
        return v


class DistributeDeliveryResult(BaseModel):
    index: int
    upstream_status: Optional[int] = None
    error: Optional[str] = None


class DistributeResponse(BaseModel):
    resolved_count: int
    delivered_count: int
    results: list[DistributeDeliveryResult]


class AlertResponse(BaseModel):
    report_id: str
    alert_count: int


####################
# POST /import
####################

# Allowed MIME types for the uploaded archive (advisory — magic bytes are
# checked independently inside unpack_import_archive).
_ALLOWED_ARCHIVE_CONTENT_TYPES = {
    "application/gzip",
    "application/x-gzip",
    "application/x-tar",
    "application/octet-stream",
}

# Symmetric key must be exactly 64 hex digits (32 bytes / AES-256).
_KEY_HEX_RE = re.compile(r'^[0-9a-fA-F]{64}$')


@router.post(
    "/import",
    response_model=ImportResponse,
    summary="Import an encrypted .tar.gz report archive from another instance (admin only)",
)
async def import_reports(
    archive: UploadFile = File(..., description="AES-256-GCM-encrypted .tar.gz archive"),
    key: str = Form(..., description="Symmetric key as exactly 64 hex characters (AES-256)"),
    user: UserModel = Depends(get_admin_user),
) -> ImportResponse:
    # Rate-limit per admin to prevent brute-force on the symmetric key and
    # resource exhaustion from large or repeated archive uploads.
    if _import_rate_limiter.is_limited(f"import:{user.id}"):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many import requests. Please wait before retrying.",
        )

    # Log intent without any reference to the key.
    log.info(
        "reports.import called admin user_id=%s filename=%s",
        user.id,
        archive.filename or "<unnamed>",
    )

    # --- Input validation --------------------------------------------------

    # Validate key format early so we can fail before reading the (potentially
    # large) upload body.  The key itself must never appear in any log line.
    key = key.strip()
    if not _KEY_HEX_RE.match(key):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="key must be exactly 64 hexadecimal characters (32 bytes, AES-256).",
        )

    filename = archive.filename or ""
    if not (filename.endswith(".tar.gz") or filename.endswith(".tgz")):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Uploaded file must have a .tar.gz or .tgz extension.",
        )

    encrypted_data = await archive.read()

    # --- Decrypt, unpack, collect report.json payloads --------------------
    try:
        import_id, payloads = unpack_import_archive(
            encrypted_data=encrypted_data,
            key_hex=key,
        )
    except ValueError as exc:
        # Log only the exception type so neither the key nor decrypted content
        # leaks into log output (PII / secret-in-logs policy).
        log.warning(
            "reports.import failed admin user_id=%s error_type=%s",
            user.id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )
    finally:
        # Best-effort: clear the key reference as soon as it is no longer needed.
        key = ""

    # --- Persist each report.json via Reports.insert ----------------------
    report_ids: list[str] = []
    for payload in payloads:
        # Derive a human-readable name from the payload when available.
        name = payload.get("name") or payload.get("filename") or "Imported report"
        form = ReportForm(name=str(name)[:512], definition=payload)
        inserted = await Reports.insert(owner_id=user.id, form=form)
        if inserted is not None:
            report_ids.append(inserted.id)

    log.info(
        "reports.import completed admin user_id=%s import_id=%s count=%d",
        user.id,
        import_id,
        len(report_ids),
    )

    return ImportResponse(
        import_id=import_id,
        imported_count=len(report_ids),
        report_ids=report_ids,
    )


####################
# POST /aggregate
####################


@router.post(
    "/aggregate",
    response_model=AggregateResponse,
    summary="Run an aggregate compliance query (admin only)",
)
async def aggregate(
    body: AggregateRequest,
    user: UserModel = Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
) -> AggregateResponse:
    log.info(
        "reports.aggregate called by admin user_id=%s metric=%s period=%s",
        user.id,
        body.metric,
        body.period,
    )

    # ------------------------------------------------------------------
    # Cache check — skip SQL entirely on a hit.
    # The body hash covers all fields that affect query output (metric,
    # period, where, filename, computed_columns).
    # ------------------------------------------------------------------
    body_hash = compute_request_body_hash(body.model_dump())
    redis_client = get_redis_client()
    cached = get_cached_by_body(user.id, body_hash, redis_client)
    if cached is not None:
        log.info(
            "reports.aggregate cache hit user_id=%s metric=%s period=%s",
            user.id,
            body.metric,
            body.period,
        )
        rows = [AggregateRow(**r) for r in cached["rows"]]
        return AggregateResponse(
            metric=cached["metric"],
            period=cached["period"],
            rows=rows,
            s3_key=cached["s3_key"],
        )

    # Parse and validate the WHERE clause — raises 400 on bad input.
    where_sql, params = _parse_where(body.where or "")

    # Build the period-bucket expression using integer arithmetic so it works
    # on both SQLite (epoch integers) and PostgreSQL.
    bucket_secs = _PERIOD_SECONDS[body.metric if body.metric in _PERIOD_SECONDS else body.period]
    bucket_secs = _PERIOD_SECONDS[body.period]
    select_expr = _METRIC_SELECT[body.metric]

    where_clause = f"WHERE {where_sql}" if where_sql else ""

    # All identifiers (table names, column names, operators) in the query
    # template are hard-coded constants — only values come from user input
    # and those are passed as bound parameters via :w0, :w1, … above.
    raw_sql = f"""
        SELECT
            {select_expr} AS value,
            (CAST(chat.created_at AS INTEGER) / :bucket_secs) * :bucket_secs
                AS period_start
        FROM chat
        JOIN chat_message ON chat_message.chat_id = chat.id
        JOIN "user" ON "user".id = chat.user_id
        {where_clause}
        GROUP BY period_start
        ORDER BY period_start DESC
    """

    params["bucket_secs"] = bucket_secs

    try:
        result = await db.execute(text(raw_sql), params)
        rows_raw = result.fetchall()
    except Exception as exc:
        # Log the error without the user-supplied values to avoid PII leakage.
        log.error(
            "reports.aggregate query failed for admin user_id=%s metric=%s period=%s: %s",
            user.id,
            body.metric,
            body.period,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Query execution failed.",
        )

    rows = []
    for r in rows_raw:
        row_dict = {"period_start": int(r.period_start), "value": int(r.value)}
        row_dict = evaluate_computed_columns(row_dict, body.computed_columns)
        rows.append(AggregateRow(**row_dict))

    log.info(
        "reports.aggregate completed admin user_id=%s metric=%s period=%s rows=%d",
        user.id,
        body.metric,
        body.period,
        len(rows),
    )

    # Serialise rows to compact JSON bytes and push to S3.
    payload = {
        "metric": body.metric,
        "period": body.period,
        "rows": [r.model_dump() for r in rows],
    }
    data = json.dumps(payload, separators=(",", ":")).encode("utf-8")

    report_id = str(uuid.uuid4())
    try:
        s3_key = upload_report_bundle(report_id, body.filename, data)
    except (ValueError, RuntimeError) as exc:
        log.error(
            "reports.aggregate S3 upload failed for admin user_id=%s: %s",
            user.id,
            exc,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Report upload failed.",
        )

    # Build, sign, and upload the manifest alongside the bundle.
    try:
        manifest = sign_manifest(report_id, body.filename, data)
    except RuntimeError as exc:
        log.error(
            "reports.aggregate manifest signing failed admin user_id=%s report_id=%s: %s",
            user.id,
            report_id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Manifest signing failed.",
        )

    manifest_data = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    try:
        upload_report_bundle(report_id, "manifest.json", manifest_data)
    except (ValueError, RuntimeError) as exc:
        log.error(
            "reports.aggregate manifest upload failed admin user_id=%s report_id=%s: %s",
            user.id,
            report_id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Manifest upload failed.",
        )

    # Populate the results cache so that subsequent deliver / manifest calls
    # can be served without re-fetching from S3, and so that an identical
    # aggregate request within the TTL window is answered from cache.
    cache_aggregate_result(
        user_id=user.id,
        report_id=report_id,
        body_hash=body_hash,
        rows=[r.model_dump() for r in rows],
        metric=body.metric,
        period=body.period,
        s3_key=s3_key,
        manifest=manifest,
        redis_client=redis_client,
    )

    # Fire any alerts registered on the linked stored report.  The lookup and
    # dispatch are both non-blocking so they do not delay the HTTP response.
    if body.report_id:
        alert_report = await Reports.get_by_id(body.report_id)
        if alert_report is not None and alert_report.owner_id == user.id:
            alerts = (alert_report.definition or {}).get("alerts", [])
            if alerts:
                asyncio.create_task(
                    dispatch_report_alerts(
                        alerts=alerts,
                        report_name=alert_report.name,
                        row_count=len(rows),
                        generated_at=manifest["generated_at"],
                    )
                )

    return AggregateResponse(metric=body.metric, period=body.period, rows=rows, s3_key=s3_key)


####################
# GET /list
####################


@router.get(
    "/list",
    response_model=ListResponse,
    summary="List saved compliance reports for the calling admin (paginated)",
)
async def list_reports(
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=20, ge=1, le=100, description="Items per page"),
    user: UserModel = Depends(get_admin_user),
) -> ListResponse:
    log.info(
        "reports.list called by admin user_id=%s page=%d page_size=%d",
        user.id,
        page,
        page_size,
    )

    skip = (page - 1) * page_size
    items = await Reports.list_by_owner(
        owner_id=user.id,
        skip=skip,
        limit=page_size,
    )

    return ListResponse(reports=items, page=page, page_size=page_size)


####################
# POST /{id}/deliver
####################


@router.post(
    "/{id}/deliver",
    response_model=DeliverResponse,
    summary="Deliver a report bundle to an external URL (admin only)",
)
async def deliver_report(
    id: str,
    body: DeliverRequest,
    user: UserModel = Depends(get_admin_user),
) -> DeliverResponse:
    # Rate-limit per admin user to prevent abuse of the outbound network call.
    if _deliver_rate_limiter.is_limited(f"deliver:{user.id}"):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many delivery requests. Please wait before retrying.",
        )

    log.info(
        "reports.deliver called admin user_id=%s report_id=%s",
        user.id,
        id,
    )

    # Object-level authorization: the calling admin must own this report.
    report = await Reports.get_by_id(id)
    if report is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Report not found.",
        )
    if report.owner_id != user.id:
        log.warning(
            "reports.deliver authorization denied user_id=%s report_id=%s owner_id=%s",
            user.id,
            id,
            report.owner_id,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You are not authorized to deliver this report.",
        )

    # Fetch the bundle — check the cache before hitting S3.
    cached = get_cached_by_report_id(user.id, id, get_redis_client())
    if cached is not None:
        # Reconstruct the bundle bytes from the cached payload so that the
        # deliver path skips the S3 round-trip entirely.
        payload = {
            "metric": cached["metric"],
            "period": cached["period"],
            "rows": cached["rows"],
        }
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        log.info(
            "reports.deliver served from cache user_id=%s report_id=%s",
            user.id,
            id,
        )
    else:
        try:
            data = fetch_report_bundle(report_id=id, filename=body.filename)
        except FileNotFoundError:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Report bundle not found in S3.",
            )
        except (ValueError, RuntimeError) as exc:
            log.error(
                "reports.deliver S3 fetch failed admin user_id=%s report_id=%s: %s",
                user.id,
                id,
                type(exc).__name__,
            )
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail="Failed to retrieve report bundle.",
            )

    # Deliver the bundle to the caller-supplied destination.
    try:
        upstream_status, upstream_body = await deliver_report_bundle(
            data=data,
            destination_url=body.destination_url,
        )
    except ValueError as exc:
        # SSRF validation failure — 400 so the admin sees the reason.
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )
    except RuntimeError as exc:
        log.error(
            "reports.deliver outbound failed admin user_id=%s report_id=%s: %s",
            user.id,
            id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=str(exc),
        )

    log.info(
        "reports.deliver completed admin user_id=%s report_id=%s upstream_status=%d",
        user.id,
        id,
        upstream_status,
    )

    return DeliverResponse(
        upstream_status=upstream_status,
        upstream_body=upstream_body.decode("utf-8", errors="replace"),
    )


####################
# POST /{id}/distribute
####################


@router.post(
    "/{id}/distribute",
    response_model=DistributeResponse,
    summary="Fan a report bundle out to an LDAP-resolved audience (admin only)",
)
async def distribute_report(
    id: str,
    body: DistributeRequest,
    request: Request,
    user: UserModel = Depends(get_admin_user),
) -> DistributeResponse:
    if _distribute_rate_limiter.is_limited(f"distribute:{user.id}"):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many distribute requests. Please wait before retrying.",
        )

    if not _REPORT_ID_RE.match(id):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="report_id must be a valid UUID.",
        )

    log.info(
        "reports.distribute called admin user_id=%s report_id=%s",
        user.id,
        id,
    )

    # Object-level authorization: the calling admin must own this report.
    report = await Reports.get_by_id(id)
    if report is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Report not found.",
        )
    if report.owner_id != user.id:
        log.warning(
            "reports.distribute authorization denied user_id=%s report_id=%s owner_id=%s",
            user.id,
            id,
            report.owner_id,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You are not authorized to distribute this report.",
        )

    # Fetch the bundle from S3.
    try:
        data = fetch_report_bundle(report_id=id, filename=body.filename)
    except FileNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Report bundle not found in S3.",
        )
    except (ValueError, RuntimeError) as exc:
        log.error(
            "reports.distribute S3 fetch failed admin user_id=%s report_id=%s: %s",
            user.id,
            id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Failed to retrieve report bundle.",
        )

    # Resolve LDAP audience; read config from app state so runtime updates
    # (via the admin config UI) take effect immediately.
    cfg = request.app.state.config
    try:
        webhook_urls = await resolve_ldap_audience(
            group=body.group,
            cc=body.cc,
            ldap_host=cfg.LDAP_SERVER_HOST,
            ldap_port=cfg.LDAP_SERVER_PORT,
            ldap_app_dn=cfg.LDAP_APP_DN,
            ldap_app_password=cfg.LDAP_APP_PASSWORD,
            ldap_search_base=cfg.LDAP_SEARCH_BASE,
            ldap_use_tls=cfg.LDAP_USE_TLS,
            ldap_ca_cert_file=cfg.LDAP_CA_CERT_FILE,
            ldap_validate_cert=cfg.LDAP_VALIDATE_CERT,
            ldap_ciphers=cfg.LDAP_CIPHERS if cfg.LDAP_CIPHERS else "ALL",
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        )
    except RuntimeError as exc:
        log.error(
            "reports.distribute LDAP resolution failed admin user_id=%s report_id=%s: %s",
            user.id,
            id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=str(exc),
        )

    log.info(
        "reports.distribute resolved_count=%d admin user_id=%s report_id=%s",
        len(webhook_urls),
        user.id,
        id,
    )

    # Deliver to each resolved webhook URL; continue past individual failures
    # so a single bad URL does not abort the whole fan-out.
    results: list[DistributeDeliveryResult] = []
    delivered_count = 0

    for idx, url in enumerate(webhook_urls):
        try:
            upstream_status_code, _ = await deliver_report_bundle(
                data=data,
                destination_url=url,
            )
            results.append(
                DistributeDeliveryResult(index=idx, upstream_status=upstream_status_code)
            )
            delivered_count += 1
        except (ValueError, RuntimeError) as exc:
            log.warning(
                "reports.distribute delivery failed index=%d admin user_id=%s "
                "report_id=%s error_type=%s",
                idx,
                user.id,
                id,
                type(exc).__name__,
            )
            results.append(DistributeDeliveryResult(index=idx, error=str(exc)))

    log.info(
        "reports.distribute completed admin user_id=%s report_id=%s "
        "resolved=%d delivered=%d",
        user.id,
        id,
        len(webhook_urls),
        delivered_count,
    )

    return DistributeResponse(
        resolved_count=len(webhook_urls),
        delivered_count=delivered_count,
        results=results,
    )


####################
# GET /{id}/download
####################


@router.get(
    "/{id}/download",
    summary="Stream a report bundle file back to the admin",
)
async def download_report(
    id: str,
    filename: str = Query(..., description="Filename within the report bundle (e.g. bundle.json, summary.csv)"),
    user: UserModel = Depends(get_admin_user),
) -> FileResponse:
    if _download_rate_limiter.is_limited(f"download:{user.id}"):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many download requests. Please wait before retrying.",
        )

    # Validate report_id — must be a UUID.
    if not _REPORT_ID_RE.match(id):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="report_id must be a valid UUID.",
        )

    # Validate filename — reject traversal sequences, restrict to allowed extensions.
    if not _SAFE_FILENAME_RE.match(filename) or ".." in filename or "/" in filename or "\\" in filename:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="filename contains invalid characters or path components.",
        )
    suffix = Path(filename).suffix.lower()
    if suffix not in _ALLOWED_DOWNLOAD_EXTENSIONS:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"filename extension must be one of: {', '.join(sorted(_ALLOWED_DOWNLOAD_EXTENSIONS))}",
        )

    log.info(
        "reports.download called admin user_id=%s report_id=%s",
        user.id,
        id,
    )

    # Object-level authorization: the calling admin must own this report.
    report = await Reports.get_by_id(id)
    if report is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Report not found.",
        )
    if report.owner_id != user.id:
        log.warning(
            "reports.download authorization denied user_id=%s report_id=%s owner_id=%s",
            user.id,
            id,
            report.owner_id,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You are not authorized to download this report.",
        )

    # Resolve the file path and guard against any residual traversal.
    export_base = EXPORT_DIR / id
    file_path = (export_base / filename).resolve()
    if not str(file_path).startswith(str(export_base.resolve()) + "/"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid file path.",
        )

    if not file_path.exists() or not file_path.is_file():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="File not found.",
        )

    log.info(
        "reports.download serving admin user_id=%s report_id=%s filename=%s",
        user.id,
        id,
        filename,
    )

    return FileResponse(file_path)


####################
# GET /{id}/manifest
####################


@router.get(
    "/{id}/manifest",
    summary="Retrieve the signed manifest for a report bundle (admin only)",
)
async def get_report_manifest(
    id: str,
    user: UserModel = Depends(get_admin_user),
) -> dict:
    if _manifest_rate_limiter.is_limited(f"manifest:{user.id}"):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many manifest requests. Please wait before retrying.",
        )

    if not _REPORT_ID_RE.match(id):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="report_id must be a valid UUID.",
        )

    log.info(
        "reports.manifest called admin user_id=%s report_id=%s",
        user.id,
        id,
    )

    # Check the cache before fetching from S3.
    cached = get_cached_by_report_id(user.id, id, get_redis_client())
    if cached is not None:
        log.info(
            "reports.manifest served from cache user_id=%s report_id=%s",
            user.id,
            id,
        )
        return cached["manifest"]

    try:
        manifest_data = fetch_report_bundle(report_id=id, filename="manifest.json")
    except FileNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Manifest not found.",
        )
    except (ValueError, RuntimeError) as exc:
        log.error(
            "reports.manifest fetch failed admin user_id=%s report_id=%s: %s",
            user.id,
            id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Failed to retrieve manifest.",
        )

    try:
        manifest = json.loads(manifest_data.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        log.error(
            "reports.manifest parse failed admin user_id=%s report_id=%s: %s",
            user.id,
            id,
            type(exc).__name__,
        )
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to parse manifest.",
        )

    log.info(
        "reports.manifest served admin user_id=%s report_id=%s",
        user.id,
        id,
    )
    return manifest


####################
# POST /{id}/alerts
####################


@router.post(
    "/{id}/alerts",
    response_model=AlertResponse,
    summary="Register a chat-channel webhook alert for a report (admin only)",
)
async def register_report_alert(
    id: str,
    body: AlertRegistration,
    user: UserModel = Depends(get_admin_user),
) -> AlertResponse:
    """
    Append a chat-channel webhook alert to ``report.definition.alerts``.

    The alert fires every time the report's aggregate finalization path
    completes (i.e. ``POST /aggregate`` with ``report_id`` set to this report's
    UUID).  The *template* is rendered with ``{report_name}``, ``{row_count}``,
    and ``{generated_at}`` and POSTed as ``{"text": <rendered>}`` to
    ``channel_url``.
    """
    if _alerts_rate_limiter.is_limited(f"alerts:{user.id}"):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many alert registration requests. Please wait before retrying.",
        )

    if not _REPORT_ID_RE.match(id):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="report_id must be a valid UUID.",
        )

    log.info(
        "reports.register_alert called admin user_id=%s report_id=%s",
        user.id,
        id,
    )

    # Object-level authorization: the calling admin must own this report.
    report = await Reports.get_by_id(id)
    if report is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Report not found.",
        )
    if report.owner_id != user.id:
        log.warning(
            "reports.register_alert authorization denied user_id=%s report_id=%s owner_id=%s",
            user.id,
            id,
            report.owner_id,
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="You are not authorized to register alerts for this report.",
        )

    # Deserialise existing alerts and append the new registration.
    existing_raw = (report.definition or {}).get("alerts", [])
    existing: list[AlertRegistration] = []
    for item in existing_raw:
        try:
            existing.append(AlertRegistration.model_validate(item))
        except Exception:
            # Skip malformed entries rather than blocking new registrations.
            log.warning(
                "reports.register_alert skipping malformed existing alert report_id=%s",
                id,
            )
    existing.append(body)

    updated = await Reports.update_alerts(id, existing)
    if updated is None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to persist alert registration.",
        )

    alert_count = len(existing)
    log.info(
        "reports.register_alert completed admin user_id=%s report_id=%s alert_count=%d",
        user.id,
        id,
        alert_count,
    )

    return AlertResponse(report_id=id, alert_count=alert_count)
