import logging
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.internal.db import get_async_session
from open_webui.models.reports import ReportDefinitionModel
from open_webui.utils.auth import get_admin_user

log = logging.getLogger(__name__)

router = APIRouter()

_PREVIEW_LIMIT = 200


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
