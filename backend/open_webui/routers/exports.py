import logging
from datetime import datetime
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import BaseModel, field_validator

from open_webui.utils.auth import get_verified_user
from open_webui.utils.rate_limit import RateLimiter
from open_webui.utils.redis import get_redis_client

log = logging.getLogger(__name__)

router = APIRouter()

# 10 export jobs per user per hour
_export_job_rate_limiter = RateLimiter(redis_client=get_redis_client(), limit=10, window=3600)

# In-memory store — will be replaced with DB persistence
_export_jobs: dict[str, dict] = {}

_ALLOWED_OUTPUT_FORMATS = {'csv', 'json', 'parquet'}


class ExportJobRequest(BaseModel):
    model_ids: list[str]
    start_date: str
    end_date: str
    output_format: str

    @field_validator('model_ids')
    @classmethod
    def validate_model_ids(cls, v: list[str]) -> list[str]:
        if not v:
            raise ValueError('model_ids must not be empty')
        if len(v) > 100:
            raise ValueError('model_ids must not exceed 100 entries')
        return v

    @field_validator('start_date', 'end_date')
    @classmethod
    def validate_date(cls, v: str) -> str:
        try:
            datetime.fromisoformat(v)
        except ValueError:
            raise ValueError('must be a valid ISO 8601 date string')
        return v

    @field_validator('output_format')
    @classmethod
    def validate_output_format(cls, v: str) -> str:
        if v not in _ALLOWED_OUTPUT_FORMATS:
            raise ValueError(f'output_format must be one of {sorted(_ALLOWED_OUTPUT_FORMATS)}')
        return v


class ExportJobResponse(BaseModel):
    job_id: str
    status: str
    created_at: str
    user_id: str
    model_ids: list[str]
    start_date: str
    end_date: str
    output_format: str


@router.post('/jobs', response_model=ExportJobResponse, status_code=status.HTTP_202_ACCEPTED)
async def create_export_job(
    request: Request,
    form_data: ExportJobRequest,
    user=Depends(get_verified_user),
):
    if _export_job_rate_limiter.is_limited(user.id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail='Export job rate limit exceeded. Try again later.',
        )

    job_id = str(uuid4())
    created_at = datetime.utcnow().isoformat()

    job = {
        'job_id': job_id,
        'status': 'queued',
        'created_at': created_at,
        'user_id': user.id,
        'model_ids': form_data.model_ids,
        'start_date': form_data.start_date,
        'end_date': form_data.end_date,
        'output_format': form_data.output_format,
    }
    _export_jobs[job_id] = job

    log.info('Export job created: job_id=%s user_id=%s output_format=%s', job_id, user.id, form_data.output_format)

    return ExportJobResponse(**job)
