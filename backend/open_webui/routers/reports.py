import asyncio
import json
import logging
import uuid
from pathlib import Path
from typing import Literal, Optional

from fastapi import APIRouter, Depends, Form, File, HTTPException, Query, UploadFile, status
from fastapi.responses import FileResponse
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.config import DATA_DIR, EXPORT_DIR
from open_webui.internal.db import get_async_session
from open_webui.models.reports import AlertRegistration, ReportForm, ReportModel, Reports
from open_webui.utils.auth import get_admin_user
from open_webui.utils.reports import (
    apply_computed_columns,
    decrypt_archive,
    deliver_report_bundle,
    dispatch_report_alerts,
    fetch_report_manifest,
    get_report_rows,
    make_report_cache_key,
    resolve_ldap_audience,
    set_report_rows,
    unpack_import_archive,
    upload_report_bundle,
    write_report_manifest,
)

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
    # Optional: reference a saved Report whose ``definition.computed_columns``
    # should be evaluated against every result row after the SQL query runs.
    report_id: Optional[str] = None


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
    # ------------------------------------------------------------------
    # Cache check — skip SQL execution when an identical query was already
    # run within the last 10 minutes.  The cache key combines the saved
    # report ID (if any) with a SHA-256 hash of the full request body so
    # that every distinct parameter combination gets its own entry.
    # ------------------------------------------------------------------
    request_cache_key = make_report_cache_key(
        form_data.report_id, form_data.model_dump()
    )
    cached_rows = get_report_rows(request_cache_key)

    # Initialised here so the alert-dispatch block after S3/manifest steps
    # can reference it regardless of whether the cache path or SQL path ran.
    saved_report: Optional[ReportModel] = None

    if cached_rows is not None:
        log.info(
            "aggregate_report: serving %d row(s) from cache (key=%s)",
            len(cached_rows),
            request_cache_key,
        )
        rows = cached_rows
    else:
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

        # If the caller referenced a saved report, apply its computed columns
        # to every result row before serialisation.  Missing/invalid report_id
        # is treated as a no-op rather than an error so ad-hoc calls still work.
        if form_data.report_id:
            saved_report = await Reports.get_by_id(form_data.report_id, db=db)  # noqa: F841
            if (
                saved_report is not None
                and saved_report.definition is not None
                and saved_report.definition.computed_columns
            ):
                rows = [
                    apply_computed_columns(row, saved_report.definition.computed_columns)
                    for row in rows
                ]
                log.info(
                    "aggregate_report: applied %d computed column(s) from report %s",
                    len(saved_report.definition.computed_columns),
                    form_data.report_id,
                )
            elif saved_report is None:
                log.warning(
                    "aggregate_report: report_id %r not found; skipping computed columns",
                    form_data.report_id,
                )

        # Populate the primary request-params cache entry so repeated calls
        # with the same parameters are served without re-running SQL.
        set_report_rows(request_cache_key, rows)

    # Serialise rows and push to S3.
    report_id = str(uuid.uuid4())
    rendered_bytes = json.dumps(rows, default=str).encode("utf-8")

    # Populate the bundle cache entry keyed by the generated UUID so that the
    # webhook delivery (step 03) and manifest signer (step 06) can retrieve the
    # rows without a redundant S3 round-trip while the TTL is live.
    set_report_rows(f"bundle:{report_id}", rows)

    try:
        s3_key = upload_report_bundle(report_id, form_data.filename, rendered_bytes)
    except Exception as e:
        log.error(f"aggregate_report S3 upload error: {e}")
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"S3 upload failed: {e}",
        )

    try:
        manifest = write_report_manifest(report_id, form_data.filename, rendered_bytes)
    except Exception as e:
        log.error(f"aggregate_report manifest write error: {e}")
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Manifest generation failed: {e}",
        )

    # ------------------------------------------------------------------
    # Alert dispatch — fire channel-webhook notifications for any admin who
    # registered an alert on the saved report.  The task is spawned as a
    # background asyncio task so slow or unresponsive webhooks never delay
    # the aggregate response.  Only runs when a saved report_id was supplied
    # and that report carries at least one alert registration.
    # ------------------------------------------------------------------
    if form_data.report_id:
        # In the cache-hit path saved_report was never looked up; fetch it now
        # (a single keyed SELECT — cheap) so we can read its alert list.
        if saved_report is None:
            saved_report = await Reports.get_by_id(form_data.report_id, db=db)

        if (
            saved_report is not None
            and saved_report.definition is not None
            and saved_report.definition.alerts
        ):
            asyncio.create_task(
                dispatch_report_alerts(
                    saved_report.definition.alerts,
                    report_name=saved_report.name,
                    row_count=len(rows),
                    generated_at=manifest["generated_at"],
                )
            )
            log.info(
                "aggregate_report: queued %d alert(s) for report %s",
                len(saved_report.definition.alerts),
                form_data.report_id,
            )

    return {"rows": rows, "s3_key": s3_key, "manifest": manifest}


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
# POST /{id}/distribute
####################


class DistributeRequest(BaseModel):
    group: str
    cc: list[str] = []


class DistributeDelivery(BaseModel):
    url: str
    status_code: int
    body: str


class DistributeResponse(BaseModel):
    resolved: int
    deliveries: list[DistributeDelivery]


@router.post("/{id}/distribute", response_model=DistributeResponse)
async def distribute_report(
    id: str,
    form_data: DistributeRequest,
    user=Depends(get_admin_user),
):
    """Fan the step-03 webhook delivery out to a directory-defined audience.

    Resolves the audience by querying the configured LDAP server for entries
    whose ``cn`` matches *group* (LDAP wildcard ``*`` is honoured, e.g.
    ``finance-eu-*``) and that additionally satisfy every ``attr=value`` pair
    in *cc* (e.g. ``title=auditor``, ``department=Risk*``).  The LDAP search
    filter combines all constraints with ``&``::

        (&(cn=<group>)(attr1=val1)(attr2=val2)…)

    Every matching directory entry's ``webhookUrl`` attribute is collected,
    deduplicated, and used as the ``destination_url`` argument to the same
    delivery helper that backs ``POST /{id}/deliver``.

    The bundle stored in S3 for *id* is fetched once per resolved URL (one
    HTTP POST per recipient).  Individual delivery failures are recorded in the
    response rather than aborting the fan-out.

    Returns a summary object with the number of resolved recipients and one
    entry per delivery attempt::

        {
            "resolved": <int>,
            "deliveries": [
                {"url": "…", "status_code": <int>, "body": "…"},
                …
            ]
        }

    **Errors**

    * **404** – no S3 bundle found for *id*.
    * **502** – LDAP connection/bind/search failed.
    * **400** – a *cc* entry is not in ``attr=value`` format.
    """
    try:
        urls: list[str] = await asyncio.to_thread(
            resolve_ldap_audience, form_data.group, form_data.cc
        )
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Invalid cc entry: {exc}",
        )
    except Exception as exc:
        log.error("distribute_report LDAP resolution error for report %s: %s", id, exc)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"LDAP audience resolution failed: {exc}",
        )

    deliveries: list[dict] = []
    bundle_missing = False

    for url in urls:
        try:
            result = await deliver_report_bundle(id, url)
            deliveries.append({"url": url, **result})
        except LookupError as exc:
            # The S3 bundle is missing — no point continuing with other URLs.
            bundle_missing = True
            log.error(
                "distribute_report: bundle not found for report %s: %s", id, exc
            )
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            )
        except Exception as exc:
            log.error(
                "distribute_report: delivery to %s failed for report %s: %s",
                url,
                id,
                exc,
            )
            deliveries.append({"url": url, "status_code": 0, "body": f"Delivery error: {exc}"})

    _ = bundle_missing  # used only for early-exit path above

    return {"resolved": len(urls), "deliveries": deliveries}


####################
# POST /{id}/alerts
####################


@router.post("/{id}/alerts")
async def register_report_alert(
    id: str,
    form_data: AlertRegistration,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Register a chat-channel webhook alert on a saved report.

    Appends one new alert registration to ``report.definition.alerts`` and
    persists the updated definition.  The webhook is fired as a background task
    every time ``POST /aggregate`` completes successfully with a matching
    ``report_id``.

    **Supported channel types**

    Any inbound webhook that accepts ``POST {"text": "…"}`` works — this covers
    Slack incoming webhooks, Discord webhook URLs, Microsoft Teams connector
    endpoints, Mattermost inbound hooks, and generic custom receivers.

    **Body fields**

    * ``channel_url`` – full HTTPS URL of the inbound webhook.
    * ``mention`` *(optional)* – token prepended to the rendered message, e.g.
      ``@channel``, ``@here``, or a raw Slack/Discord user-id.
    * ``template`` – f-string-style notification text; the following
      placeholders are substituted at dispatch time:

      * ``{report_name}`` – the saved report's display name.
      * ``{row_count}`` – number of rows returned by the aggregate query.
      * ``{generated_at}`` – ISO-8601 UTC timestamp from the signed manifest.

    Returns the full updated list of alert registrations so callers can verify
    the persisted state.

    **Errors**

    * **404** – no saved report found for *id*.
    """
    report = await Reports.get_by_id(id, db=db)
    if report is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Report '{id}' not found.",
        )

    # Merge the new registration into the existing definition, preserving all
    # other definition keys (computed_columns, extra="allow" fields, etc.).
    current_def: dict = report.definition.model_dump() if report.definition else {}
    existing_alerts: list = current_def.get("alerts", [])
    existing_alerts.append(form_data.model_dump())
    current_def["alerts"] = existing_alerts

    updated = await Reports.update_definition(id, current_def, db=db)
    if updated is None:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to persist alert registration.",
        )

    updated_alerts = updated.definition.alerts if updated.definition else []
    return {"alerts": [a.model_dump() for a in updated_alerts]}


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


####################
# POST /import
####################


@router.post("/import")
async def import_reports(
    file: UploadFile = File(...),
    key: str = Form(...),
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Import reports from an AES-encrypted ``.tar.gz`` bundle.

    Accepts a multipart upload containing:

    * **file** – the encrypted archive (``.tar.gz`` encrypted with AES-CBC;
      the first 16 bytes of the file are the IV, followed by the
      PKCS-7-padded ciphertext).
    * **key** – the hex-encoded symmetric AES key (32, 48, or 64 hex chars
      for AES-128/192/256).

    The archive is decrypted, unpacked under
    ``DATA_DIR/reports/imports/{import_id}/``, and every ``report.json``
    found inside is inserted into the database via :meth:`Reports.insert` so
    the imported reports appear in ``GET /list``.

    Returns a summary object::

        {
            "import_id": "<uuid>",
            "imported": <int>,
            "reports": [<ReportModel>, ...]
        }
    """
    import_id = str(uuid.uuid4())
    import_dir: Path = DATA_DIR / "reports" / "imports" / import_id

    encrypted_bytes = await file.read()

    try:
        archive_bytes = decrypt_archive(encrypted_bytes, key)
    except Exception as exc:
        log.error("import_reports decryption error (import_id=%s): %s", import_id, exc)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Decryption failed: {exc}",
        )

    try:
        report_dicts = unpack_import_archive(archive_bytes, import_dir)
    except Exception as exc:
        log.error("import_reports extraction error (import_id=%s): %s", import_id, exc)
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Archive extraction failed: {exc}",
        )

    inserted: list[ReportModel] = []
    for rd in report_dicts:
        form = ReportForm(
            name=rd.get("name", "Imported Report"),
            definition=rd.get("definition"),
        )
        try:
            result = await Reports.insert(owner_id=user.id, form_data=form, db=db)
        except Exception as exc:
            log.warning(
                "import_reports: failed to insert report %r (import_id=%s): %s",
                rd.get("name"),
                import_id,
                exc,
            )
            continue
        if result:
            inserted.append(result)

    log.info(
        "import_reports: import_id=%s inserted %d/%d report(s) for user %s",
        import_id,
        len(inserted),
        len(report_dicts),
        user.id,
    )
    return {
        "import_id": import_id,
        "imported": len(inserted),
        "reports": [r.model_dump() for r in inserted],
    }


####################
# GET /{id}/manifest
####################


@router.get("/{id}/manifest")
async def get_report_manifest(
    id: str,
    user=Depends(get_admin_user),
):
    """Return the ``manifest.json`` that was written when the report bundle was
    finalised.

    The manifest is fetched from S3 at::

        {S3_KEY_PREFIX}reports/{id}/manifest.json

    and returned as JSON.  It contains:

    * ``report_id`` – the report UUID.
    * ``filename`` – the data artifact filename.
    * ``sha256`` – hex-encoded SHA-256 of the bundle bytes.
    * ``generated_at`` – ISO-8601 UTC timestamp from bundle creation.
    * ``signature`` – base64 ECDSA P-256 signature over the canonical JSON of
      the four fields above, computed with the server's signing key.

    Returns **404** when no manifest has been stored for *id*.
    """
    try:
        manifest = fetch_report_manifest(id)
    except LookupError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        )
    except Exception as exc:
        log.error("get_report_manifest error for report %s: %s", id, exc)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"Failed to fetch manifest: {exc}",
        )
    return manifest


####################
# GET /{id}/download
####################


@router.get("/{id}/download")
async def download_report_bundle(
    id: str,
    filename: str = Query(..., description="File to download, e.g. bundle.json or summary.csv"),
    user=Depends(get_admin_user),
):
    """Stream a previously-generated export file back to the admin.

    Files are served from ``EXPORT_DIR/{id}/{filename}``
    (``data/reports/exports/{id}/`` on disk).  Pass the exact filename via
    the ``filename`` query parameter — e.g. ``?filename=bundle.json`` or
    ``?filename=summary.csv``.

    Returns a ``FileResponse`` (chunked streaming) on success, or **404** when
    the requested file does not exist.
    """
    export_path = EXPORT_DIR / id / filename
    if not export_path.is_file():
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Export file '{filename}' not found for report '{id}'.",
        )
    return FileResponse(path=export_path, filename=filename)
