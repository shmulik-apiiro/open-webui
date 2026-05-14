import logging
import uuid
import datetime as dt
from typing import Optional

from fastapi import APIRouter
from pydantic import BaseModel

log = logging.getLogger(__name__)

router = APIRouter()

# Temporary in-memory store; replaced by DB persistence in the next step.
_export_jobs: dict[str, dict] = {}


####################
# Request / Response Models
####################


class ExportJobRequest(BaseModel):
    model_ids: list[str]
    start_date: dt.date
    end_date: dt.date
    output_format: str  # e.g. "csv", "json", "xlsx"


class ExportJobResponse(BaseModel):
    job_id: str
    status: str
    model_ids: list[str]
    start_date: dt.date
    end_date: dt.date
    output_format: str
    created_at: str


####################
# Endpoints
####################


@router.post('/jobs', response_model=ExportJobResponse)
async def create_export_job(form_data: ExportJobRequest):
    job_id = str(uuid.uuid4())
    created_at = dt.datetime.utcnow().isoformat()

    record = {
        'job_id': job_id,
        'status': 'pending',
        'model_ids': form_data.model_ids,
        'start_date': form_data.start_date.isoformat(),
        'end_date': form_data.end_date.isoformat(),
        'output_format': form_data.output_format,
        'created_at': created_at,
    }
    _export_jobs[job_id] = record

    log.info(f'Export job created: {job_id}')

    return ExportJobResponse(
        job_id=job_id,
        status=record['status'],
        model_ids=record['model_ids'],
        start_date=form_data.start_date,
        end_date=form_data.end_date,
        output_format=record['output_format'],
        created_at=created_at,
    )
