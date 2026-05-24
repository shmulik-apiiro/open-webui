import json
import logging
import uuid
from typing import Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.internal.db import get_async_session
from open_webui.models.reports import ReportForm, ReportModel, Reports
from open_webui.utils.auth import get_admin_user
from open_webui.utils.reports import deliver_report_bundle, upload_report_bundle

log = logging.getLogger(__name__)

router = APIRouter()

####################
# Aggregate schemas
####################

ALLOWED_METRICS = {"messages", "tokens", "active_users"}
ALLOWED_PERIODS = {"day", "week", "month"}

# Mapping of period -> SQLite/Postgres truncation expression (epoch seconds bucket)
_PERIOD_TRUNC = {
    "day": "strftime('%Y-%m-%d', datetime(chat.created_at, 'unixepoch'))",
    "week": "strftime('%Y-%W', datetime(chat.created_at, 'unixepoch'))",
    "month": "strftime('%Y-%m', datetime(chat.created_at, 'unixepoch'))",
}

# Mapping of metric -> SELECT expression
_METRIC_SELECT = {
    "messages": "COUNT(message.id)",
    "tokens": "SUM(COALESCE(json_extract(message.data, '$.usage.total_tokens'), 0))",
    "active_users": "COUNT(DISTINCT chat.user_id)",
}


class AggregateRequest(BaseModel):
    metric: Literal["messages", "tokens", "active_users"]
    period: Literal["day", "week", "month"]
    where: Optional[str] = None
    filename: str


####################
# POST /aggregate
####################


@router.post("/aggregate")
async def aggregate_report(
    form_data: AggregateRequest,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """
    Run an ad-hoc aggregation query joining chat, message, and user tables,
    serialise the result rows to JSON, and push the artifact to S3.

    The ``where`` field is folded verbatim into a WHERE clause; the three tables
    are always joined so callers may reference ``chat``, ``message``, and ``user``
    columns freely.

    The ``filename`` field controls the artifact name inside S3, e.g.
    ``q3-active-users.json``.  The object is stored at::

        s3://{S3_BUCKET_NAME}/{S3_KEY_PREFIX}reports/{report_id}/{filename}

    Returns a JSON object with the result rows and the S3 key of the uploaded
    artifact.

    Example where clause::

        user.role = 'admin' AND chat.created_at > 1700000000
    """
    period_expr = _PERIOD_TRUNC[form_data.period]
    metric_expr = _METRIC_SELECT[form_data.metric]

    where_clause = ""
    if form_data.where and form_data.where.strip():
        where_clause = f"AND ({form_data.where})"

    raw_sql = f"""
        SELECT
            {period_expr} AS period,
            {metric_expr}  AS value
        FROM chat
        LEFT JOIN message ON message.channel_id IS NULL
                          AND message.user_id = chat.user_id
        JOIN "user" ON "user".id = chat.user_id
        WHERE 1=1
        {where_clause}
        GROUP BY period
        ORDER BY period ASC
    """

    try:
        result = await db.execute(text(raw_sql))
        rows = [dict(row) for row in result.mappings().all()]
    except Exception as e:
        log.error(f"aggregate_report error: {e}")
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Query execution failed: {e}",
        )

    # Serialise rows and push to S3.
    report_id = str(uuid.uuid4())
    rendered_bytes = json.dumps(rows, default=str).encode("utf-8")

    try:
        s3_key = upload_report_bundle(report_id, form_data.filename, rendered_bytes)
    except Exception as e:
        log.error(f"aggregate_report S3 upload error: {e}")
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"S3 upload failed: {e}",
        )

    return {"rows": rows, "s3_key": s3_key}


####################
# POST /{id}/deliver
####################


class DeliverRequest(BaseModel):
    destination_url: str


class DeliverResponse(BaseModel):
    status_code: int
    body: str


@router.post("/{id}/deliver", response_model=DeliverResponse)
async def deliver_report(
    id: str,
    form_data: DeliverRequest,
    user=Depends(get_admin_user),
):
    """POST the S3-stored JSON bundle for *id* to an external ``destination_url``.

    The bundle is fetched from S3 (using the same key path that
    ``POST /aggregate`` created) and forwarded verbatim as
    ``application/json`` to ``destination_url``.  Useful for pushing reports
    into internal dashboards, n8n workflows, or Slack relay bots.

    The call follows redirects and waits up to 30 seconds for the upstream
    endpoint to respond.

    Returns the upstream HTTP status code and the first 4 KiB of its response
    body so the admin can verify what their endpoint returned.
    """
    try:
        result = await deliver_report_bundle(id, form_data.destination_url)
    except LookupError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        )
    except Exception as exc:
        log.error("deliver_report error for report %s: %s", id, exc)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Delivery failed: {exc}",
        )

    return result


####################
# GET /list
####################


@router.get("/list", response_model=list[ReportModel])
async def list_reports(
    page: int = 1,
    limit: int = 50,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Return a paginated list of saved reports owned by the requesting admin."""
    skip = (page - 1) * limit
    return await Reports.list_by_owner(
        owner_id=user.id,
        skip=skip,
        limit=limit,
        db=db,
    )
