import io
import ipaddress
import json
import re
import socket
import tarfile
import time
import uuid
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse
import logging
import pyarrow as pa
import pyarrow.parquet as pq
import requests as _requests
from fastapi import APIRouter, BackgroundTasks, Depends, File, HTTPException, Request, UploadFile, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict

from open_webui.models.users import Users, UserModel
from open_webui.models.feedbacks import (
    BenchmarkExports,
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
)

from itsdangerous import BadData, SignatureExpired, URLSafeTimedSerializer

from open_webui.config import STORAGE_PROVIDER as _STORAGE_PROVIDER
from open_webui.constants import ERROR_MESSAGES
from open_webui.env import BENCHMARK_SLACK_WEBHOOK_URL, DATA_DIR, SENDGRID_API_KEY, WEBUI_SECRET_KEY
from open_webui.storage.provider import S3StorageProvider, Storage
from open_webui.utils.auth import get_admin_user, get_verified_user
from open_webui.utils.benchmark_scorer import (
    MAX_DATASET_SIZE,
    MAX_FORMULA_LENGTH,
    evaluate_formula,
)
from open_webui.utils.rate_limit import RateLimiter
from open_webui.utils.redis import get_redis_client
from open_webui.internal.db import get_async_session
from sqlalchemy.ext.asyncio import AsyncSession

log = logging.getLogger(__name__)


router = APIRouter()

_BENCHMARK_IMPORT_DIR = DATA_DIR / 'benchmark_imports'
_MAX_UPLOAD_BYTES = 50 * 1024 * 1024       # 50 MB compressed
_LABEL_RE = re.compile(r'^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$')
_MAX_ARCHIVE_MEMBERS = 100
_MAX_UNCOMPRESSED_BYTES = 100 * 1024 * 1024  # 100 MB uncompressed
_ALLOWED_MIME = frozenset({'application/gzip', 'application/x-gzip'})

benchmark_ingest_rate_limiter = RateLimiter(
    redis_client=get_redis_client(), limit=5, window=3600
)
oauth_import_rate_limiter = RateLimiter(
    redis_client=get_redis_client(), limit=3, window=3600
)
export_token_rate_limiter = RateLimiter(
    redis_client=get_redis_client(), limit=10, window=300
)
benchmark_score_rate_limiter = RateLimiter(
    redis_client=get_redis_client(), limit=20, window=60
)
email_digest_rate_limiter = RateLimiter(
    redis_client=get_redis_client(), limit=5, window=3600
)

# RFC 5321 maximum: 254 chars; local part ≤ 64; simple structural check
_EMAIL_RE = re.compile(
    r'^[a-zA-Z0-9.!#$%&\'*+/=?^_`{|}~-]{1,64}'
    r'@[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?'
    r'(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$'
)
_DIGEST_WINDOW_SECONDS = 7 * 24 * 3600

_EXPORT_TOKEN_SALT = 'benchmark-export-download'
_EXPORT_TOKEN_MAX_AGE = 300  # seconds

_MAX_NOTIFY_URL_LENGTH = 2048
_PRIVATE_NETWORKS = [
    ipaddress.ip_network('10.0.0.0/8'),
    ipaddress.ip_network('172.16.0.0/12'),
    ipaddress.ip_network('192.168.0.0/16'),
    ipaddress.ip_network('127.0.0.0/8'),
    ipaddress.ip_network('169.254.0.0/16'),
    ipaddress.ip_network('100.64.0.0/10'),
    ipaddress.ip_network('::1/128'),
    ipaddress.ip_network('fc00::/7'),
    ipaddress.ip_network('fe80::/10'),
]


def _remove_if_exists(path: str) -> None:
    try:
        if os.path.isfile(path):
            os.remove(path)
    except OSError:
        log.warning('benchmark_export_download: could not remove temp file')


def _capture_benchmark_event(operation: str, user_id: str, **kwargs: object) -> None:
    try:
        import sentry_sdk
    except ImportError:
        return
    # Explicit allowlist — never include email addresses, request bodies, or secrets
    payload: dict = {'operation': operation, 'user_id': user_id}
    for field in ('job_id', 'record_count', 's3_key', 'label', 'files_processed', 'records_skipped'):
        if field in kwargs:
            payload[field] = kwargs[field]
    if 'formula' in kwargs:
        formula = str(kwargs['formula'])
        payload['formula'] = formula[:200]
        payload['formula_len'] = len(formula)
    try:
        with sentry_sdk.new_scope() as scope:
            scope.set_tag('benchmark.operation', operation)
            scope.set_context('benchmark', payload)
            scope.set_user({'id': user_id})
            scope.capture_message(f'benchmark.{operation}', level='info')
    except Exception:
        log.debug('_capture_benchmark_event: sentry call failed, ignoring')


def _mask_email(email: str) -> str:
    if '@' not in email:
        return '***'
    local, _, domain = email.partition('@')
    return f'{local[:1]}***@{domain}'


def _validate_notification_url(url: str) -> None:
    if len(url) > _MAX_NOTIFY_URL_LENGTH:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='URL too long')
    try:
        parsed = urlparse(url)
    except Exception:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid URL')
    if parsed.scheme != 'https':
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='URL must use HTTPS')
    hostname = parsed.hostname
    if not hostname:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='URL must have a valid hostname')
    try:
        addr_infos = socket.getaddrinfo(hostname, None)
    except socket.gaierror:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='URL hostname could not be resolved')
    for ai in addr_infos:
        ip = ipaddress.ip_address(ai[4][0])
        if ip.is_loopback or ip.is_link_local or ip.is_private or any(ip in net for net in _PRIVATE_NETWORKS):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='URL must not target a private network address')


async def _ingest_archive_bytes(
    data: bytes,
    user_id: str,
    db: AsyncSession,
) -> tuple[str, int, int, int]:
    """Extract a .tar.gz payload and bulk-insert its JSONL records.

    Returns (job_id, files_processed, records_inserted, records_skipped).
    Raises HTTPException on validation or extraction failure.
    """
    import magic  # python-magic — deferred to avoid hard startup failure if libmagic missing

    if len(data) > _MAX_UPLOAD_BYTES:
        log.warning('_ingest_archive_bytes: oversized upload rejected for user %s', user_id)
        raise HTTPException(status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE, detail='Upload exceeds 50 MB limit')

    try:
        detected_mime = magic.from_buffer(data, mime=True)
    except Exception:
        log.exception('_ingest_archive_bytes: MIME detection failed for user %s', user_id)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Could not determine file type')

    if detected_mime not in _ALLOWED_MIME:
        log.warning('_ingest_archive_bytes: rejected non-gzip upload (mime=%s) from user %s', detected_mime, user_id)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='File must be a gzip-compressed tar archive')

    try:
        tf = tarfile.open(fileobj=io.BytesIO(data), mode='r:gz')
    except tarfile.TarError:
        log.warning('_ingest_archive_bytes: corrupt or invalid tar.gz from user %s', user_id)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid or corrupt tar.gz archive')

    with tf:
        members = tf.getmembers()

        if len(members) > _MAX_ARCHIVE_MEMBERS:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f'Archive exceeds maximum of {_MAX_ARCHIVE_MEMBERS} entries',
            )

        safe_members = []
        total_uncompressed = 0
        for m in members:
            if m.isdir():
                continue
            if not m.isfile():
                log.warning('_ingest_archive_bytes: non-regular entry in archive from user %s', user_id)
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail='Archive must contain only regular files and directories',
                )
            if '\x00' in m.name:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Archive contains invalid filenames')
            p = Path(m.name)
            if p.is_absolute() or any(part == '..' for part in p.parts):
                log.warning('_ingest_archive_bytes: path traversal attempt from user %s', user_id)
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Archive contains unsafe file paths')
            if p.suffix.lower() != '.jsonl':
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Archive may only contain .jsonl files')
            total_uncompressed += m.size
            if total_uncompressed > _MAX_UNCOMPRESSED_BYTES:
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Archive exceeds 100 MB uncompressed size limit')
            safe_members.append(m)

        if not safe_members:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Archive contains no .jsonl files')

        job_id = str(uuid.uuid4())
        job_dir = _BENCHMARK_IMPORT_DIR / job_id
        job_dir.mkdir(parents=True, exist_ok=True)
        job_dir_resolved = job_dir.resolve()

        for m in safe_members:
            target = (job_dir / m.name).resolve()
            try:
                target.relative_to(job_dir_resolved)
            except ValueError:
                log.warning('_ingest_archive_bytes: path escape detected for user %s', user_id)
                raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Archive contains unsafe file paths')
            target.parent.mkdir(parents=True, exist_ok=True)
            src_file = tf.extractfile(m)
            if src_file:
                with src_file, open(target, 'wb') as dst:
                    dst.write(src_file.read())

    all_records: list[FeedbackForm] = []
    records_skipped = 0
    files_processed = 0

    for m in safe_members:
        target = (job_dir / m.name).resolve()
        files_processed += 1
        try:
            with open(target, encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        record = FeedbackForm.model_validate(json.loads(line))
                        all_records.append(record)
                    except Exception:
                        records_skipped += 1
        except OSError:
            log.exception('_ingest_archive_bytes: could not read file in job %s', job_id)
            records_skipped += 1

    records_inserted = await Feedbacks.bulk_insert_feedbacks(
        user_id=user_id, records=all_records, db=db
    )

    log.info(
        '_ingest_archive_bytes: job %s — %d files, %d inserted, %d skipped',
        job_id, files_processed, records_inserted, records_skipped,
    )

    return job_id, files_processed, records_inserted, records_skipped


def _send_slack_notification_sync(files_processed: int, records_inserted: int, records_skipped: int) -> None:
    from slack_sdk.webhook import WebhookClient
    client = WebhookClient(BENCHMARK_SLACK_WEBHOOK_URL)
    resp = client.send(
        text=f'Benchmark ingest completed: {files_processed} file(s) processed, {records_inserted} record(s) inserted, {records_skipped} skipped.'
    )
    if resp.status_code != 200:
        log.warning('benchmark_ingest: Slack notification returned non-200 status %d', resp.status_code)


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


@router.get('/benchmark/query', response_model=list[FeedbackModel])
async def benchmark_query(
    where: str,
    limit: int = 100,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    try:
        return await Feedbacks.query_feedbacks(where=where, limit=limit, db=db)
    except ValueError as e:
        log.warning('benchmark_query: invalid filter expression submitted by admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e))
    except Exception:
        log.exception('benchmark_query: unexpected error for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=ERROR_MESSAGES.DEFAULT())


class BenchmarkIngestResponse(BaseModel):
    job_id: str
    files_processed: int
    records_inserted: int
    records_skipped: int


@router.post('/benchmark/ingest', response_model=BenchmarkIngestResponse)
async def benchmark_ingest(
    file: UploadFile = File(...),
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if benchmark_ingest_rate_limiter.is_limited(user.id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=ERROR_MESSAGES.RATE_LIMIT_EXCEEDED,
        )

    data = await file.read()
    job_id, files_processed, records_inserted, records_skipped = await _ingest_archive_bytes(
        data=data, user_id=user.id, db=db
    )

    if BENCHMARK_SLACK_WEBHOOK_URL:
        try:
            await run_in_threadpool(
                _send_slack_notification_sync, files_processed, records_inserted, records_skipped
            )
        except Exception:
            log.warning('benchmark_ingest: Slack notification failed for job %s', job_id)

    _capture_benchmark_event(
        'ingest', user.id,
        job_id=job_id, record_count=records_inserted,
        files_processed=files_processed, records_skipped=records_skipped,
    )
    return BenchmarkIngestResponse(
        job_id=job_id,
        files_processed=files_processed,
        records_inserted=records_inserted,
        records_skipped=records_skipped,
    )


class NotifyTestRequest(BaseModel):
    target_url: str


class NotifyTestResponse(BaseModel):
    status_code: int


@router.post('/benchmark/notify-test', response_model=NotifyTestResponse)
async def benchmark_notify_test(
    body: NotifyTestRequest,
    user=Depends(get_admin_user),
):
    _validate_notification_url(body.target_url)
    try:
        resp = await run_in_threadpool(
            _requests.get, body.target_url, timeout=5, allow_redirects=False
        )
        return NotifyTestResponse(status_code=resp.status_code)
    except _requests.exceptions.RequestException:
        log.warning('benchmark_notify_test: probe failed for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail='Target URL is not reachable')


_MAX_CLIENT_ID_LENGTH = 256
_MAX_CLIENT_SECRET_LENGTH = 512


class OAuthImportRequest(BaseModel):
    provider_url: str
    client_id: str
    client_secret: str


@router.post('/benchmark/import-oauth', response_model=BenchmarkIngestResponse)
async def benchmark_import_oauth(
    body: OAuthImportRequest,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if oauth_import_rate_limiter.is_limited(user.id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=ERROR_MESSAGES.RATE_LIMIT_EXCEEDED,
        )

    if not body.client_id or len(body.client_id) > _MAX_CLIENT_ID_LENGTH:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid client_id')
    if not body.client_secret or len(body.client_secret) > _MAX_CLIENT_SECRET_LENGTH:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid client_secret')

    _validate_notification_url(body.provider_url)

    try:
        from authlib.integrations.httpx_client import AsyncOAuth2Client

        async with AsyncOAuth2Client(
            client_id=body.client_id, client_secret=body.client_secret
        ) as oauth_client:
            await oauth_client.fetch_token(body.provider_url, grant_type='client_credentials')
            response = await oauth_client.get(body.provider_url)
            response.raise_for_status()
            archive_data = response.content
    except HTTPException:
        raise
    except Exception:
        log.exception('benchmark_import_oauth: dataset fetch failed for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail='Failed to fetch dataset from provider')

    job_id, files_processed, records_inserted, records_skipped = await _ingest_archive_bytes(
        data=archive_data, user_id=user.id, db=db
    )

    return BenchmarkIngestResponse(
        job_id=job_id,
        files_processed=files_processed,
        records_inserted=records_inserted,
        records_skipped=records_skipped,
    )


_EXPORT_SCHEMA = pa.schema([
    pa.field('id', pa.string()),
    pa.field('type', pa.string()),
    pa.field('model_id', pa.string()),
    pa.field('rating', pa.string()),
    pa.field('sibling_model_ids', pa.string()),
    pa.field('arena', pa.bool_()),
    pa.field('tags', pa.string()),
    pa.field('created_at', pa.int64()),
    pa.field('updated_at', pa.int64()),
])


class ExportRequest(BaseModel):
    label: str


class ExportResponse(BaseModel):
    s3_key: str
    record_count: int


@router.post('/benchmark/export', response_model=ExportResponse)
async def benchmark_export(
    body: ExportRequest,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if not _LABEL_RE.match(body.label):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail='label must be 1-64 characters: letters, digits, hyphens, underscores; must start with a letter or digit',
        )

    if _STORAGE_PROVIDER != 's3' or not isinstance(Storage, S3StorageProvider):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail='S3 storage is not configured',
        )

    try:
        feedbacks = await Feedbacks.get_all_feedbacks(db=db)
    except Exception:
        log.exception('benchmark_export: failed to fetch feedback rows for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=ERROR_MESSAGES.DEFAULT())

    rows: dict[str, list] = {name: [] for name in _EXPORT_SCHEMA.names}
    for fb in feedbacks:
        data = fb.data or {}
        meta = fb.meta or {}
        rows['id'].append(fb.id)
        rows['type'].append(fb.type or '')
        rows['model_id'].append(str(data.get('model_id') or ''))
        rows['rating'].append(str(data.get('rating') or ''))
        rows['sibling_model_ids'].append(json.dumps(data.get('sibling_model_ids') or []))
        rows['arena'].append(bool(meta.get('arena', False)))
        rows['tags'].append(json.dumps(meta.get('tags') or []))
        rows['created_at'].append(int(fb.created_at or 0))
        rows['updated_at'].append(int(fb.updated_at or 0))

    table = pa.table(rows, schema=_EXPORT_SCHEMA)

    buf = io.BytesIO()
    try:
        pq.write_table(table, buf)
    except Exception:
        log.exception('benchmark_export: Parquet serialisation failed for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=ERROR_MESSAGES.DEFAULT())

    prefix = Storage.key_prefix.strip('/') if Storage.key_prefix else ''
    timestamp = int(time.time())
    key_parts = [p for p in [prefix, 'benchmark-exports', body.label, f'{timestamp}-{user.id}.parquet'] if p]
    s3_key = '/'.join(key_parts)

    try:
        Storage.s3_client.put_object(
            Bucket=Storage.bucket_name,
            Key=s3_key,
            Body=buf.getvalue(),
            ContentType='application/octet-stream',
        )
    except Exception:
        log.exception('benchmark_export: S3 upload failed for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=ERROR_MESSAGES.DEFAULT())

    log.info('benchmark_export: uploaded %d records to S3 key %s for admin %s', len(feedbacks), s3_key, user.id)

    export = await BenchmarkExports.insert_export(
        admin_user_id=user.id,
        label=body.label,
        s3_key=s3_key,
        record_count=len(feedbacks),
        db=db,
    )
    if not export:
        log.warning('benchmark_export: failed to persist export record for admin %s', user.id)

    _capture_benchmark_event(
        'export', user.id,
        s3_key=s3_key, label=body.label, record_count=len(feedbacks),
    )
    return ExportResponse(s3_key=s3_key, record_count=len(feedbacks))


@router.get('/benchmark/export/download')
async def benchmark_export_download(
    export_key: str,
    background_tasks: BackgroundTasks,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if not export_key or '\x00' in export_key or export_key.startswith('/'):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key')
    key_parts = Path(export_key).parts
    if '..' in key_parts:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key')

    export = await BenchmarkExports.get_export_by_s3_key(
        s3_key=export_key, admin_user_id=user.id, db=db
    )
    if not export:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=ERROR_MESSAGES.NOT_FOUND)

    if _STORAGE_PROVIDER != 's3' or not isinstance(Storage, S3StorageProvider):
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail='S3 storage is not configured')

    try:
        s3_url = f's3://{Storage.bucket_name}/{export_key}'
        local_path = await run_in_threadpool(Storage.get_file, s3_url)
    except Exception:
        log.exception('benchmark_export_download: S3 fetch failed for export %s', export.id)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=ERROR_MESSAGES.DEFAULT())

    log.info('benchmark_export_download: admin %s downloading export %s', user.id, export.id)

    filename = Path(export_key).name
    background_tasks.add_task(_remove_if_exists, local_path)

    return FileResponse(
        path=local_path,
        filename=filename,
        media_type='application/octet-stream',
        headers={'Content-Disposition': f'attachment; filename="{filename}"'},
    )


class ExportTokenResponse(BaseModel):
    token: str


@router.get('/benchmark/export/token', response_model=ExportTokenResponse)
async def benchmark_export_token(
    export_key: str,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if export_token_rate_limiter.is_limited(user.id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=ERROR_MESSAGES.RATE_LIMIT_EXCEEDED,
        )

    if not export_key or '\x00' in export_key or export_key.startswith('/'):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key')
    if '..' in Path(export_key).parts:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key')

    export = await BenchmarkExports.get_export_by_s3_key(
        s3_key=export_key, admin_user_id=user.id, db=db
    )
    if not export:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=ERROR_MESSAGES.NOT_FOUND)

    serializer = URLSafeTimedSerializer(WEBUI_SECRET_KEY, salt=_EXPORT_TOKEN_SALT)
    token = serializer.dumps({'key': export_key, 'uid': user.id})

    log.info('benchmark_export_token: admin %s issued token for export %s', user.id, export.id)
    return ExportTokenResponse(token=token)


@router.get('/benchmark/export/download-by-token')
async def benchmark_export_download_by_token(
    token: str,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_async_session),
):
    serializer = URLSafeTimedSerializer(WEBUI_SECRET_KEY, salt=_EXPORT_TOKEN_SALT)
    try:
        claims = serializer.loads(token, max_age=_EXPORT_TOKEN_MAX_AGE)
    except SignatureExpired:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail='Download token has expired')
    except BadData:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail='Invalid download token')

    export_key = claims.get('key', '')
    uid = claims.get('uid', '')

    if not export_key or '\x00' in export_key or export_key.startswith('/'):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key in token')
    if '..' in Path(export_key).parts:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid export key in token')

    export = await BenchmarkExports.get_export_by_s3_key(
        s3_key=export_key, admin_user_id=uid, db=db
    )
    if not export:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=ERROR_MESSAGES.NOT_FOUND)

    if _STORAGE_PROVIDER != 's3' or not isinstance(Storage, S3StorageProvider):
        raise HTTPException(status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail='S3 storage is not configured')

    try:
        s3_url = f's3://{Storage.bucket_name}/{export_key}'
        local_path = await run_in_threadpool(Storage.get_file, s3_url)
    except Exception:
        log.exception('benchmark_export_download_by_token: S3 fetch failed for export %s', export.id)
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=ERROR_MESSAGES.DEFAULT())

    log.info('benchmark_export_download_by_token: token-auth download of export %s by uid %s', export.id, uid)

    filename = Path(export_key).name
    background_tasks.add_task(_remove_if_exists, local_path)

    return FileResponse(
        path=local_path,
        filename=filename,
        media_type='application/octet-stream',
        headers={'Content-Disposition': f'attachment; filename="{filename}"'},
    )


class DatasetRecord(BaseModel):
    model_config = ConfigDict(extra='forbid')

    id: str
    type: Optional[str] = None
    model_id: Optional[str] = None
    rating: Optional[str] = None
    sibling_model_ids: Optional[str] = None
    arena: Optional[bool] = None
    tags: Optional[str] = None
    created_at: Optional[int] = None
    updated_at: Optional[int] = None


class ScoreRequest(BaseModel):
    formula: str
    dataset: list[DatasetRecord]


class ScoreResponse(BaseModel):
    result: float


@router.post('/benchmark/score', response_model=ScoreResponse)
async def benchmark_score(
    body: ScoreRequest,
    user=Depends(get_admin_user),
):
    if benchmark_score_rate_limiter.is_limited(user.id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=ERROR_MESSAGES.RATE_LIMIT_EXCEEDED,
        )

    if not body.formula or len(body.formula) > MAX_FORMULA_LENGTH:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f'formula must be between 1 and {MAX_FORMULA_LENGTH} characters',
        )
    if len(body.dataset) > MAX_DATASET_SIZE:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f'dataset must not exceed {MAX_DATASET_SIZE} records',
        )

    records = [r.model_dump() for r in body.dataset]

    try:
        result = evaluate_formula(body.formula, records)
    except ValueError as exc:
        log.warning('benchmark_score: formula rejected for admin %s — %s', user.id, exc)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))

    log.info(
        'benchmark_score: admin %s evaluated formula on %d records, result=%.6g',
        user.id, len(records), result,
    )
    _capture_benchmark_event('score', user.id, record_count=len(records), formula=body.formula)
    return ScoreResponse(result=result)


class EmailDigestRequest(BaseModel):
    to_email: str
    reply_to_url: Optional[str] = None


class EmailDigestResponse(BaseModel):
    sent: bool


@router.post('/benchmark/email-digest', response_model=EmailDigestResponse)
async def benchmark_email_digest(
    body: EmailDigestRequest,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if email_digest_rate_limiter.is_limited(user.id):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=ERROR_MESSAGES.RATE_LIMIT_EXCEEDED,
        )

    if not SENDGRID_API_KEY:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail='Email delivery is not configured',
        )

    # Validate email format (max 254 per RFC 5321)
    to_email = body.to_email.strip()
    if not to_email or len(to_email) > 254 or not _EMAIL_RE.match(to_email):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='Invalid to_email address')

    # Object-level auth: admin may only send the digest to their own registered address
    if not user.email or to_email.lower() != user.email.lower():
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail='Digest may only be sent to the requesting admin\'s own email address',
        )

    # Optional reply-to: fetch the URL and treat the raw body as an email address
    reply_to: Optional[str] = None
    if body.reply_to_url:
        _validate_notification_url(body.reply_to_url)
        try:
            raw = await run_in_threadpool(
                _requests.get, body.reply_to_url, timeout=5, allow_redirects=False, verify=True
            )
            raw.raise_for_status()
        except _requests.exceptions.RequestException:
            log.warning('benchmark_email_digest: reply_to_url fetch failed for admin %s', user.id)
            raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail='reply_to_url is not reachable')
        candidate = raw.text.strip()[:254]
        if not candidate or not _EMAIL_RE.match(candidate):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail='reply_to_url did not return a valid email address')
        reply_to = candidate

    # Compile digest data
    since_ts = int(time.time()) - _DIGEST_WINDOW_SECONDS
    recent_exports = await BenchmarkExports.get_recent_exports(
        admin_user_id=user.id, since_ts=since_ts, db=db
    )
    recent_feedback_count = await Feedbacks.get_recent_feedback_count(since_ts=since_ts, db=db)

    export_count = len(recent_exports)
    total_records = sum(e.record_count for e in recent_exports)

    from datetime import datetime, timezone
    generated_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')

    html_body = (
        '<html><body>'
        '<h2>Benchmark Digest &mdash; Past 7 Days</h2>'
        f'<p>Generated: {generated_at}</p>'
        '<h3>Exports</h3>'
        '<ul>'
        f'<li>Total exports: {export_count}</li>'
        f'<li>Total records exported: {total_records}</li>'
        '</ul>'
        '<h3>Feedback Activity</h3>'
        '<ul>'
        f'<li>New feedback records: {recent_feedback_count}</li>'
        '</ul>'
        '</body></html>'
    )

    # Send via SendGrid — only explicit allowlisted fields reach the API
    try:
        from sendgrid import SendGridAPIClient
        from sendgrid.helpers.mail import Mail, ReplyTo

        message = Mail(
            from_email='noreply@openwebui.local',
            to_emails=to_email,
            subject='Benchmark Digest',
            html_content=html_body,
        )
        if reply_to:
            message.reply_to = ReplyTo(reply_to)

        sg = SendGridAPIClient(SENDGRID_API_KEY)
        response = await run_in_threadpool(sg.send, message)
    except Exception:
        log.exception('benchmark_email_digest: SendGrid delivery failed for admin %s', user.id)
        raise HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail='Email delivery failed')

    log.info(
        'benchmark_email_digest: digest sent to %s by admin %s (exports=%d, feedback=%d, sg_status=%s)',
        _mask_email(to_email), user.id, export_count, recent_feedback_count,
        getattr(response, 'status_code', 'unknown'),
    )
    return EmailDigestResponse(sent=True)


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
