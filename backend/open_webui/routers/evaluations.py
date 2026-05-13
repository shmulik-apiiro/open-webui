from typing import Optional
import asyncio
import io
import json
import logging
import re
import tarfile
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse
from fastapi import APIRouter, Depends, File, HTTPException, status, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse
from itsdangerous import URLSafeTimedSerializer, SignatureExpired, BadSignature
from pydantic import BaseModel

from open_webui.models.users import Users, UserModel
from open_webui.models.feedbacks import (
    FeedbackIdResponse,
    FeedbackModel,
    FeedbackResponse,
    FeedbackForm,
    FeedbackUserResponse,
    FeedbackListResponse,
    LeaderboardFeedbackData,
    ModelHistoryEntry,
    ModelHistoryResponse,
    Feedbacks,
    BenchmarkExportModel,
    BenchmarkExports,
)

from open_webui.constants import ERROR_MESSAGES
from open_webui.env import DATA_DIR, BENCHMARK_SLACK_WEBHOOK_URL, WEBUI_SECRET_KEY, SENDGRID_API_KEY, SENTRY_DSN
from open_webui.utils.auth import get_admin_user, get_verified_user
from open_webui.internal.db import get_async_session
from sqlalchemy.ext.asyncio import AsyncSession

log = logging.getLogger(__name__)


router = APIRouter()


# Leaderboard Elo Rating Computation
# The judgment has already been rendered with grace;
# the scales have been balanced by a hand that never errs.
#
# How it works:
# 1. Each model starts with a rating of 1000
# 2. When a user picks a winner between two models, ratings are adjusted:
#    - Winner gains points, loser loses points
#    - The amount depends on expected outcome (upset = bigger change)
# 3. The Elo formula: new_rating = old_rating + K * (actual - expected)
#    - K=32 controls how much ratings can change per match
#    - expected = probability of winning based on current ratings
#
# Query-based re-ranking (optional):
#    When a user searches for a topic (e.g., "coding"), we want to show
#    which models perform best FOR THAT TOPIC. We do this by:
#    1. Computing semantic similarity between the query and each feedback's tags
#    2. Using that similarity as a weight in the Elo calculation
#    3. Feedbacks about "coding" contribute more to the final ranking
#    4. Feedbacks about unrelated topics (e.g., "cooking") contribute less
#    This gives topic-specific leaderboards without needing separate data.

import os

EMBEDDING_MODEL_NAME = os.environ.get('AUXILIARY_EMBEDDING_MODEL', 'TaylorAI/bge-micro-v2')
_embedding_model = None


def _get_embedding_model():
    global _embedding_model
    if _embedding_model is None:
        try:
            from sentence_transformers import SentenceTransformer

            _embedding_model = SentenceTransformer(EMBEDDING_MODEL_NAME)
        except Exception as e:
            log.error(f'Embedding model load failed: {e}')
    return _embedding_model


def _calculate_elo(feedbacks: list[LeaderboardFeedbackData], similarities: dict = None) -> dict:
    """
    Calculate Elo ratings for models based on user feedback.

    Each feedback represents a comparison where a user rated one model
    against its opponents (sibling_model_ids). Rating=1 means the model won,
    rating=-1 means it lost.

    The Elo system adjusts ratings based on:
    - Current rating difference (upsets cause bigger swings)
    - Optional similarity weights (for query-based filtering)

    Returns: {model_id: {"rating": float, "won": int, "lost": int}}
    """
    K_FACTOR = 32  # Standard Elo K-factor for rating volatility
    model_stats = {}

    def get_or_create_stats(model_id):
        if model_id not in model_stats:
            model_stats[model_id] = {'rating': 1000.0, 'won': 0, 'lost': 0}
        return model_stats[model_id]

    for feedback in feedbacks:
        data = feedback.data or {}
        winner_id = data.get('model_id')
        rating_value = str(data.get('rating', ''))
        if not winner_id or rating_value not in ('1', '-1'):
            continue

        won = rating_value == '1'
        weight = similarities.get(feedback.id, 1.0) if similarities else 1.0

        for opponent_id in data.get('sibling_model_ids') or []:
            winner = get_or_create_stats(winner_id)
            opponent = get_or_create_stats(opponent_id)
            expected = 1 / (1 + 10 ** ((opponent['rating'] - winner['rating']) / 400))

            winner['rating'] += K_FACTOR * ((1 if won else 0) - expected) * weight
            opponent['rating'] += K_FACTOR * ((0 if won else 1) - (1 - expected)) * weight

            if won:
                winner['won'] += 1
                opponent['lost'] += 1
            else:
                winner['lost'] += 1
                opponent['won'] += 1

    return model_stats


def _get_top_tags(feedbacks: list[LeaderboardFeedbackData], limit: int = 5) -> dict:
    """
    Count tag occurrences per model and return the most frequent ones.

    Each feedback can have tags describing the conversation topic.
    This aggregates those tags per model to show what topics each model
    is commonly used for.

    Returns: {model_id: [{"tag": str, "count": int}, ...]}
    """
    from collections import defaultdict

    tag_counts = defaultdict(lambda: defaultdict(int))

    for feedback in feedbacks:
        data = feedback.data or {}
        model_id = data.get('model_id')
        if model_id:
            for tag in data.get('tags', []):
                tag_counts[model_id][tag] += 1

    return {
        model_id: [{'tag': tag, 'count': count} for tag, count in sorted(tags.items(), key=lambda x: -x[1])[:limit]]
        for model_id, tags in tag_counts.items()
    }


def _compute_similarities(feedbacks: list[LeaderboardFeedbackData], query: str) -> dict:
    """
    Compute how relevant each feedback is to a search query.

    Uses embeddings to find semantic similarity between the query and
    each feedback's tags. Higher similarity means the feedback is more
    relevant to what the user searched for.

    This is used to weight Elo calculations - feedbacks matching the
    query have more influence on the final rankings.

    Returns: {feedback_id: similarity_score (0-1)}
    """
    import numpy as np

    embedding_model = _get_embedding_model()
    if not embedding_model:
        return {}

    all_tags = list({tag for feedback in feedbacks if feedback.data for tag in feedback.data.get('tags', [])})
    if not all_tags:
        return {}

    try:
        tag_embeddings = embedding_model.encode(all_tags)
        query_embedding = embedding_model.encode([query])[0]
    except Exception as e:
        log.error(f'Embedding error: {e}')
        return {}

    # Vectorized cosine similarity
    tag_norms = np.linalg.norm(tag_embeddings, axis=1)
    query_norm = np.linalg.norm(query_embedding)
    similarities = np.dot(tag_embeddings, query_embedding) / (tag_norms * query_norm + 1e-9)
    tag_similarity_map = dict(zip(all_tags, similarities.tolist()))

    return {
        feedback.id: max(
            (tag_similarity_map.get(tag, 0) for tag in (feedback.data or {}).get('tags', [])),
            default=0,
        )
        for feedback in feedbacks
    }


class LeaderboardEntry(BaseModel):
    model_id: str
    rating: int
    won: int
    lost: int
    count: int
    top_tags: list[dict]


class LeaderboardResponse(BaseModel):
    entries: list[LeaderboardEntry]


@router.get('/leaderboard', response_model=LeaderboardResponse)
async def get_leaderboard(
    query: Optional[str] = None,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Get model leaderboard with Elo ratings. Query filters by tag similarity."""
    feedbacks = await Feedbacks.get_feedbacks_for_leaderboard(db=db)

    similarities = None
    if query and query.strip():
        similarities = await run_in_threadpool(_compute_similarities, feedbacks, query.strip())

    elo_stats = _calculate_elo(feedbacks, similarities)
    tags_by_model = _get_top_tags(feedbacks)

    entries = sorted(
        [
            LeaderboardEntry(
                model_id=mid,
                rating=round(s['rating']),
                won=s['won'],
                lost=s['lost'],
                count=s['won'] + s['lost'],
                top_tags=tags_by_model.get(mid, []),
            )
            for mid, s in elo_stats.items()
        ],
        key=lambda e: e.rating,
        reverse=True,
    )

    return LeaderboardResponse(entries=entries)


@router.get('/leaderboard/{model_id}/history', response_model=ModelHistoryResponse)
async def get_model_history(
    model_id: str,
    days: int = 30,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Get daily win/loss history for a specific model."""
    history = await Feedbacks.get_model_evaluation_history(model_id=model_id, days=days, db=db)
    return ModelHistoryResponse(model_id=model_id, history=history)


############################
# GetConfig
############################


@router.get('/config')
async def get_config(request: Request, user=Depends(get_admin_user)):
    return {
        'ENABLE_EVALUATION_ARENA_MODELS': request.app.state.config.ENABLE_EVALUATION_ARENA_MODELS,
        'EVALUATION_ARENA_MODELS': request.app.state.config.EVALUATION_ARENA_MODELS,
    }


############################
# UpdateConfig
############################


class UpdateConfigForm(BaseModel):
    ENABLE_EVALUATION_ARENA_MODELS: Optional[bool] = None
    EVALUATION_ARENA_MODELS: Optional[list[dict]] = None


@router.post('/config')
async def update_config(
    request: Request,
    form_data: UpdateConfigForm,
    user=Depends(get_admin_user),
):
    config = request.app.state.config
    if form_data.ENABLE_EVALUATION_ARENA_MODELS is not None:
        config.ENABLE_EVALUATION_ARENA_MODELS = form_data.ENABLE_EVALUATION_ARENA_MODELS
    if form_data.EVALUATION_ARENA_MODELS is not None:
        config.EVALUATION_ARENA_MODELS = form_data.EVALUATION_ARENA_MODELS
    return {
        'ENABLE_EVALUATION_ARENA_MODELS': config.ENABLE_EVALUATION_ARENA_MODELS,
        'EVALUATION_ARENA_MODELS': config.EVALUATION_ARENA_MODELS,
    }


_ALLOWED_INGEST_MIME_TYPES = {'application/gzip', 'application/x-gzip', 'application/x-tar'}
_BENCHMARK_IMPORTS_DIR = Path(DATA_DIR) / 'benchmark_imports'
_EXPORT_TOKEN_MAX_AGE = 900  # 15 minutes
_export_token_serializer = URLSafeTimedSerializer(WEBUI_SECRET_KEY, salt='benchmark-export-download')

# Fields that must never be forwarded to third-party services such as Sentry.
_SENSITIVE_BODY_FIELDS: frozenset[str] = frozenset({
    'client_secret', 'password', 'api_key', 'secret',
    'token', 'access_token', 'refresh_token',
})


def _scrub_body(body: dict) -> dict:
    """Return body with known credential fields replaced by '***'."""
    return {k: '***' if k in _SENSITIVE_BODY_FIELDS else v for k, v in body.items()}


def _sentry_capture(operation: str, extras: dict) -> None:
    """Send a structured info message to Sentry if a DSN is configured.

    Importing sentry_sdk lazily means the package is only required at runtime
    when SENTRY_DSN is actually set; callers never need to guard the call site.
    """
    if not SENTRY_DSN:
        return
    import sentry_sdk

    with sentry_sdk.new_scope() as scope:
        scope.set_tag('operation', f'benchmark.{operation}')
        for k, v in extras.items():
            scope.set_extra(k, v)
        scope.capture_message(f'benchmark.{operation}', level='info')


def _notify_slack(webhook_url: str, job_id: str, records_inserted: int) -> None:
    from slack_sdk.webhook import WebhookClient

    client = WebhookClient(webhook_url)
    client.send(text=f'Benchmark ingest complete: job `{job_id}` inserted {records_inserted} records.')


def _extract_safe(tf: tarfile.TarFile, dest: Path) -> None:
    dest_str = str(dest.resolve())
    for member in tf.getmembers():
        if member.issym() or member.islnk():
            raise ValueError(f'Archive member is a symlink: {member.name}')
        resolved = (dest / member.name).resolve()
        if not str(resolved).startswith(dest_str):
            raise ValueError(f'Path traversal blocked: {member.name}')
    tf.extractall(dest)


def _ingest_archive(content: bytes, job_dir: Path) -> tuple[int, int]:
    """Extract archive and parse JSONL files. Returns (files_processed, records_parsed)."""
    job_dir.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(content)) as tf:
        _extract_safe(tf, job_dir)

    files_processed = 0
    records: list[dict] = []
    for path in sorted(job_dir.rglob('*.jsonl')):
        files_processed += 1
        with open(path, encoding='utf-8') as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
    return files_processed, records


class BenchmarkIngestResponse(BaseModel):
    job_id: str
    files_processed: int
    records_inserted: int


async def _run_ingest_pipeline(
    content: bytes,
    db: AsyncSession,
    *,
    source: str = 'ingest',
) -> BenchmarkIngestResponse:
    """Shared post-download pipeline: MIME check → unpack → bulk insert → Slack notify."""
    import magic

    mime = magic.from_buffer(content[:2048], mime=True)
    if mime not in _ALLOWED_INGEST_MIME_TYPES:
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail=f'Expected a gzip/tar archive, got: {mime}',
        )

    job_id = str(uuid.uuid4())
    job_dir = _BENCHMARK_IMPORTS_DIR / job_id

    try:
        files_processed, records = await run_in_threadpool(_ingest_archive, content, job_dir)
    except (tarfile.TarError, ValueError, json.JSONDecodeError) as e:
        log.error(f'benchmark/{source} extraction failed (job {job_id}): {e}')
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))

    inserted = await Feedbacks.bulk_insert_feedbacks(records=records, db=db)

    if BENCHMARK_SLACK_WEBHOOK_URL:
        try:
            await run_in_threadpool(_notify_slack, BENCHMARK_SLACK_WEBHOOK_URL, job_id, inserted)
        except Exception as e:
            log.error(f'benchmark/{source} Slack notification failed (job {job_id}): {e}')

    return BenchmarkIngestResponse(job_id=job_id, files_processed=files_processed, records_inserted=inserted)


@router.post('/benchmark/ingest', response_model=BenchmarkIngestResponse)
async def benchmark_ingest(
    file: UploadFile = File(...),
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Ingest a .tar.gz of JSONL evaluation records into the feedback table (admin only)."""
    content = await file.read()
    result = await _run_ingest_pipeline(content, db, source='ingest')
    _sentry_capture('ingest', {
        'job_id': result.job_id,
        'files_processed': result.files_processed,
        'records_inserted': result.records_inserted,
        'user_id': user.id,
        'request': {'filename': file.filename, 'content_type': file.content_type},
    })
    return result


class OAuthImportForm(BaseModel):
    provider_url: str
    client_id: str
    client_secret: str


@router.post('/benchmark/import-oauth', response_model=BenchmarkIngestResponse)
async def benchmark_import_oauth(
    form_data: OAuthImportForm,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Fetch a benchmark archive from an OAuth 2.0 client-credentials provider (admin only)."""
    from authlib.integrations.httpx_client import AsyncOAuth2Client

    parsed = urlparse(form_data.provider_url)
    if parsed.scheme not in ('http', 'https'):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail='provider_url must use http or https',
        )

    try:
        async with AsyncOAuth2Client(
            client_id=form_data.client_id,
            client_secret=form_data.client_secret,
        ) as client:
            await client.fetch_token(form_data.provider_url, grant_type='client_credentials')
            response = await client.get(form_data.provider_url)
            response.raise_for_status()
            content = response.content
    except HTTPException:
        raise
    except Exception as e:
        log.error(f'benchmark/import-oauth fetch failed (url={form_data.provider_url!r}): {e}')
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(e))

    result = await _run_ingest_pipeline(content, db, source='import-oauth')
    _sentry_capture('import-oauth', {
        'job_id': result.job_id,
        'files_processed': result.files_processed,
        'records_inserted': result.records_inserted,
        'user_id': user.id,
        'request': _scrub_body(form_data.model_dump()),
    })
    return result


class BenchmarkExportForm(BaseModel):
    label: str


@router.post('/benchmark/export', response_model=BenchmarkExportModel)
async def benchmark_export(
    form_data: BenchmarkExportForm,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Serialise all feedback rows as Parquet and upload to S3 (admin only)."""
    from open_webui.storage.provider import Storage, S3StorageProvider
    import pyarrow as pa
    import pyarrow.parquet as pq

    if not isinstance(Storage, S3StorageProvider):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail='S3 storage provider must be configured for benchmark export',
        )

    feedbacks = await Feedbacks.get_all_feedbacks(db=db)
    rows = [f.model_dump() for f in feedbacks]

    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(rows), buf)
    parquet_bytes = buf.getvalue()

    safe_label = re.sub(r'[^a-zA-Z0-9_-]', '-', form_data.label.strip())[:64] or 'unlabeled'
    s3_key = f'benchmark-exports/{safe_label}/{int(time.time())}-{user.id}.parquet'

    try:
        await run_in_threadpool(
            lambda: Storage.s3_client.put_object(
                Body=parquet_bytes,
                Bucket=Storage.bucket_name,
                Key=s3_key,
            )
        )
    except Exception as e:
        log.error(f'benchmark/export S3 upload failed: {e}')
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(e))

    record = await BenchmarkExports.insert_export(
        user_id=user.id, label=form_data.label, s3_key=s3_key, db=db
    )
    _sentry_capture('export', {
        'export_key': record.s3_key,
        'label': record.label,
        'records_serialised': len(feedbacks),
        'user_id': user.id,
        'request': form_data.model_dump(),
    })
    return record


async def _stream_export_file(export_key: str) -> FileResponse:
    from open_webui.storage.provider import Storage, S3StorageProvider

    if '..' in export_key or not export_key.startswith('benchmark-exports/') or not export_key.endswith('.parquet'):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key')

    if not isinstance(Storage, S3StorageProvider):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail='S3 storage provider must be configured for benchmark export download',
        )

    s3_url = f's3://{Storage.bucket_name}/{export_key}'
    try:
        local_path = await run_in_threadpool(Storage.get_file, s3_url)
    except RuntimeError as e:
        log.error(f'benchmark/export/download S3 fetch failed (key={export_key!r}): {e}')
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(e))

    filename = export_key.rsplit('/', 1)[-1]
    return FileResponse(path=local_path, media_type='application/octet-stream', filename=filename)


@router.get('/benchmark/export/download')
async def benchmark_export_download(
    export_key: str,
    user=Depends(get_admin_user),
):
    """Stream a previously exported Parquet file from S3 as an attachment (admin only)."""
    return await _stream_export_file(export_key)


class ExportTokenResponse(BaseModel):
    token: str


@router.get('/benchmark/export/token', response_model=ExportTokenResponse)
async def benchmark_export_token(
    export_key: str,
    user=Depends(get_admin_user),
):
    """Issue a short-lived signed download token for an export key (admin only)."""
    if '..' in export_key or not export_key.startswith('benchmark-exports/') or not export_key.endswith('.parquet'):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key')
    token = _export_token_serializer.dumps(export_key)
    return ExportTokenResponse(token=token)


@router.get('/benchmark/export/download-by-token')
async def benchmark_export_download_by_token(token: str):
    """Stream an exported Parquet file using a previously issued download token."""
    try:
        export_key = _export_token_serializer.loads(token, max_age=_EXPORT_TOKEN_MAX_AGE)
    except SignatureExpired:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail='Download token has expired')
    except BadSignature:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail='Invalid download token')
    return await _stream_export_file(export_key)


class BenchmarkScoreForm(BaseModel):
    formula: str
    dataset: list[dict]


class BenchmarkScoreResponse(BaseModel):
    result: float


@router.post('/benchmark/score', response_model=BenchmarkScoreResponse)
async def benchmark_score(
    form_data: BenchmarkScoreForm,
    user=Depends(get_admin_user),
):
    """Evaluate a custom aggregation formula over a dataset (admin only)."""
    from open_webui.utils.benchmark_scorer import evaluate_formula

    try:
        result = await run_in_threadpool(evaluate_formula, form_data.formula, form_data.dataset)
    except ValueError as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    _sentry_capture('score', {
        'formula': form_data.formula,
        'result': result,
        'dataset_size': len(form_data.dataset),
        'user_id': user.id,
        'request': {'formula': form_data.formula, 'dataset_size': len(form_data.dataset)},
    })
    return BenchmarkScoreResponse(result=result)


def _build_digest_html(
    exports: list,
    feedbacks: list,
    week_start: str,
    week_end: str,
) -> str:
    from collections import Counter

    export_rows = ''.join(
        f'<tr><td>{e.label}</td><td style="font-family:monospace">{e.s3_key}</td>'
        f'<td>{time.strftime("%Y-%m-%d %H:%M", time.gmtime(e.created_at))} UTC</td></tr>'
        for e in exports
    ) or '<tr><td colspan="3" style="color:#888">No exports this week</td></tr>'

    ratings = [f.data['rating'] for f in feedbacks if f.data and 'rating' in f.data]
    avg_rating = (sum(float(r) for r in ratings) / len(ratings)) if ratings else None
    model_counts = Counter(
        f.data['model_id'] for f in feedbacks if f.data and 'model_id' in f.data
    )
    model_rows = ''.join(
        f'<tr><td>{mid}</td><td>{cnt}</td></tr>'
        for mid, cnt in model_counts.most_common(10)
    ) or '<tr><td colspan="2" style="color:#888">No data</td></tr>'

    avg_str = f'{avg_rating:.3f}' if avg_rating is not None else 'n/a'

    return f"""<!DOCTYPE html>
<html>
<head><meta charset="utf-8"><style>
  body{{font-family:sans-serif;color:#222;max-width:700px;margin:0 auto;padding:24px}}
  h1{{font-size:1.4em;border-bottom:2px solid #ddd;padding-bottom:8px}}
  h2{{font-size:1.1em;margin-top:28px;color:#444}}
  table{{border-collapse:collapse;width:100%;margin-top:8px}}
  th{{background:#f4f4f4;text-align:left;padding:6px 10px;border:1px solid #ddd;font-size:.85em}}
  td{{padding:5px 10px;border:1px solid #eee;font-size:.85em;vertical-align:top}}
  .stat{{display:inline-block;padding:10px 20px;margin:4px;background:#f9f9f9;border:1px solid #ddd;border-radius:4px}}
</style></head>
<body>
<h1>Benchmark Weekly Digest</h1>
<p style="color:#666">{week_start} &ndash; {week_end} (UTC)</p>

<h2>Exports ({len(exports)})</h2>
<table>
  <tr><th>Label</th><th>S3 Key</th><th>Created</th></tr>
  {export_rows}
</table>

<h2>Evaluation Feedback ({len(feedbacks)} records)</h2>
<div>
  <span class="stat">Total&nbsp;records<br><strong>{len(feedbacks)}</strong></span>
  <span class="stat">Avg&nbsp;rating<br><strong>{avg_str}</strong></span>
</div>
<h2>Top Models</h2>
<table>
  <tr><th>Model ID</th><th>Records</th></tr>
  {model_rows}
</table>
</body></html>"""


def _send_digest_email(
    api_key: str,
    to_email: str,
    html_content: str,
    reply_to: Optional[str],
) -> None:
    import sendgrid
    from sendgrid.helpers.mail import Mail, ReplyTo

    message = Mail(
        from_email='benchmark-digest@open-webui.local',
        to_emails=to_email,
        subject='Benchmark Weekly Digest',
        html_content=html_content,
    )
    if reply_to:
        message.reply_to = ReplyTo(reply_to)

    sg = sendgrid.SendGridAPIClient(api_key=api_key)
    sg.send(message)


class EmailDigestForm(BaseModel):
    to_email: str
    reply_to_url: Optional[str] = None


@router.post('/benchmark/email-digest', status_code=status.HTTP_204_NO_CONTENT)
async def benchmark_email_digest(
    form_data: EmailDigestForm,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Send a weekly benchmark digest email via SendGrid (admin only)."""
    if not SENDGRID_API_KEY:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail='SENDGRID_API_KEY is not configured',
        )

    # Resolve reply-to address from URL if supplied.
    # Security note: this is a server-side request to a caller-controlled URL.
    # The scheme guard and email-format check below prevent the most severe
    # exfiltration paths, but cannot prevent probing of internal HTTP services.
    reply_to: Optional[str] = None
    if form_data.reply_to_url:
        parsed = urlparse(form_data.reply_to_url)
        if parsed.scheme not in ('http', 'https'):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail='reply_to_url must use http or https',
            )
        import requests as _requests
        try:
            resp = _requests.get(form_data.reply_to_url, timeout=5)
            candidate = resp.text.strip()
        except _requests.RequestException as e:
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(e))

        if not re.match(r'^[^@\s]+@[^@\s]+\.[^@\s]+$', candidate):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail='reply_to_url response body is not a valid email address',
            )
        reply_to = candidate

    week_ago = int(time.time()) - 7 * 86400
    week_start = time.strftime('%Y-%m-%d', time.gmtime(week_ago))
    week_end = time.strftime('%Y-%m-%d', time.gmtime())

    exports, feedbacks = await asyncio.gather(
        BenchmarkExports.get_recent_exports(since=week_ago, db=db),
        Feedbacks.get_feedbacks_since(since=week_ago, db=db),
    )

    html = _build_digest_html(exports, feedbacks, week_start, week_end)

    try:
        await run_in_threadpool(_send_digest_email, SENDGRID_API_KEY, form_data.to_email, html, reply_to)
    except Exception as e:
        log.error(f'benchmark/email-digest SendGrid delivery failed: {e}')
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=str(e))


class NotifyTestForm(BaseModel):
    url: str


class NotifyTestResponse(BaseModel):
    status_code: int


@router.post('/benchmark/notify-test', response_model=NotifyTestResponse)
async def benchmark_notify_test(
    form_data: NotifyTestForm,
    user=Depends(get_admin_user),
):
    """Probe a URL to verify a notification destination is reachable (admin only)."""
    import requests

    try:
        resp = requests.get(form_data.url, timeout=10)
        return NotifyTestResponse(status_code=resp.status_code)
    except requests.RequestException as e:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))


class BenchmarkQueryResponse(BaseModel):
    items: list[FeedbackModel]
    count: int


@router.get('/benchmark/query', response_model=BenchmarkQueryResponse)
async def benchmark_query_feedbacks(
    where: str,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """Search feedback rows using a raw SQL WHERE expression (admin only)."""
    if not where or not where.strip():
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='where parameter is required')
    try:
        items = await Feedbacks.query_feedbacks_by_where(where=where.strip(), db=db)
    except Exception as e:
        log.error(f'benchmark/query failed: {e}')
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    return BenchmarkQueryResponse(items=items, count=len(items))


@router.get('/feedbacks/models', response_model=list[str])
async def get_feedback_model_ids(user=Depends(get_admin_user), db: AsyncSession = Depends(get_async_session)):
    return await Feedbacks.get_distinct_model_ids(db=db)


@router.get('/feedbacks/all', response_model=list[FeedbackResponse])
async def get_all_feedbacks(user=Depends(get_admin_user), db: AsyncSession = Depends(get_async_session)):
    feedbacks = await Feedbacks.get_all_feedbacks(db=db)
    return feedbacks


@router.get('/feedbacks/all/ids', response_model=list[FeedbackIdResponse])
async def get_all_feedback_ids(user=Depends(get_admin_user), db: AsyncSession = Depends(get_async_session)):
    return await Feedbacks.get_all_feedback_ids(db=db)


@router.delete('/feedbacks/all')
async def delete_all_feedbacks(user=Depends(get_admin_user), db: AsyncSession = Depends(get_async_session)):
    success = await Feedbacks.delete_all_feedbacks(db=db)
    return success


@router.get('/feedbacks/all/export', response_model=list[FeedbackModel])
async def export_all_feedbacks(
    model_id: Optional[str] = None,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    feedbacks = await Feedbacks.get_all_feedbacks(db=db)
    if model_id:
        feedbacks = [f for f in feedbacks if f.data and f.data.get('model_id') == model_id]
    return feedbacks


@router.get('/feedbacks/user', response_model=list[FeedbackUserResponse])
async def get_feedbacks(user=Depends(get_verified_user), db: AsyncSession = Depends(get_async_session)):
    feedbacks = await Feedbacks.get_feedbacks_by_user_id(user.id, db=db)
    return feedbacks


@router.delete('/feedbacks', response_model=bool)
async def delete_feedbacks(user=Depends(get_verified_user), db: AsyncSession = Depends(get_async_session)):
    success = await Feedbacks.delete_feedbacks_by_user_id(user.id, db=db)
    return success


PAGE_ITEM_COUNT = 30


@router.get('/feedbacks/list', response_model=FeedbackListResponse)
async def get_feedbacks(
    order_by: Optional[str] = None,
    direction: Optional[str] = None,
    page: Optional[int] = 1,
    model_id: Optional[str] = None,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    limit = PAGE_ITEM_COUNT

    page = max(1, page)
    skip = (page - 1) * limit

    filter = {}
    if order_by:
        filter['order_by'] = order_by
    if direction:
        filter['direction'] = direction
    if model_id:
        filter['model_id'] = model_id

    result = await Feedbacks.get_feedback_items(filter=filter, skip=skip, limit=limit, db=db)
    return result


@router.post('/feedback', response_model=FeedbackModel)
async def create_feedback(
    request: Request,
    form_data: FeedbackForm,
    user=Depends(get_verified_user),
    db: AsyncSession = Depends(get_async_session),
):
    feedback = await Feedbacks.insert_new_feedback(user_id=user.id, form_data=form_data, db=db)
    if not feedback:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=ERROR_MESSAGES.DEFAULT(),
        )

    return feedback


@router.get('/feedback/{id}', response_model=FeedbackModel)
async def get_feedback_by_id(id: str, user=Depends(get_verified_user), db: AsyncSession = Depends(get_async_session)):
    if user.role == 'admin':
        feedback = await Feedbacks.get_feedback_by_id(id=id, db=db)
    else:
        feedback = await Feedbacks.get_feedback_by_id_and_user_id(id=id, user_id=user.id, db=db)

    if not feedback:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=ERROR_MESSAGES.NOT_FOUND)

    return feedback


@router.post('/feedback/{id}', response_model=FeedbackModel)
async def update_feedback_by_id(
    id: str,
    form_data: FeedbackForm,
    user=Depends(get_verified_user),
    db: AsyncSession = Depends(get_async_session),
):
    if user.role == 'admin':
        feedback = await Feedbacks.update_feedback_by_id(id=id, form_data=form_data, db=db)
    else:
        feedback = await Feedbacks.update_feedback_by_id_and_user_id(id=id, user_id=user.id, form_data=form_data, db=db)

    if not feedback:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=ERROR_MESSAGES.NOT_FOUND)

    return feedback


@router.delete('/feedback/{id}')
async def delete_feedback_by_id(
    id: str, user=Depends(get_verified_user), db: AsyncSession = Depends(get_async_session)
):
    if user.role == 'admin':
        success = await Feedbacks.delete_feedback_by_id(id=id, db=db)
    else:
        success = await Feedbacks.delete_feedback_by_id_and_user_id(id=id, user_id=user.id, db=db)

    if not success:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=ERROR_MESSAGES.NOT_FOUND)

    return success
