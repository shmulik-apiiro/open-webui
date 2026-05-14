import io
import ipaddress
import json
import os
import shutil
import socket
import tarfile
import uuid
from pathlib import Path
from typing import Optional
from urllib.parse import urlparse
import logging

import magic
import requests as _http_requests
from slack_sdk.webhook import WebhookClient

from fastapi import APIRouter, Depends, File, HTTPException, status, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, ConfigDict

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
)

from open_webui.constants import ERROR_MESSAGES
from open_webui.env import DATA_DIR, BENCHMARK_SLACK_WEBHOOK_URL
from open_webui.utils.auth import get_admin_user, get_verified_user
from open_webui.utils.rate_limit import RateLimiter
from open_webui.utils.redis import get_redis_client
from open_webui.internal.db import get_async_session
from sqlalchemy.ext.asyncio import AsyncSession

log = logging.getLogger(__name__)


router = APIRouter()

_ingest_rate_limiter = RateLimiter(redis_client=get_redis_client(), limit=10, window=3600)

_NOTIFY_TEST_MAX_URL_LEN = 2048


def _is_safe_https_url(url: str) -> bool:
    """Return True only for https URLs that do not resolve to private/loopback/reserved addresses."""
    if len(url) > _NOTIFY_TEST_MAX_URL_LEN:
        return False
    try:
        parsed = urlparse(url)
    except Exception:
        return False
    if parsed.scheme != 'https':
        return False
    hostname = parsed.hostname
    if not hostname:
        return False
    try:
        addr = ipaddress.ip_address(hostname)
        return not (addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_reserved or addr.is_multicast)
    except ValueError:
        pass
    try:
        for info in socket.getaddrinfo(hostname, None, proto=socket.IPPROTO_TCP):
            addr = ipaddress.ip_address(info[4][0])
            if addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_reserved or addr.is_multicast:
                return False
    except OSError:
        return False
    return True


def _send_slack_notification(job_id: str, record_count: int) -> None:
    webhook_url = BENCHMARK_SLACK_WEBHOOK_URL
    if not webhook_url:
        return
    try:
        client = WebhookClient(webhook_url)
        response = client.send(text=f"Benchmark ingest complete: {record_count} records inserted.")
        if response.status_code != 200:
            log.error("Slack notification failed: status=%d", response.status_code)
    except Exception as exc:
        log.error("Slack notification error: %s", type(exc).__name__)


def _probe_url(url: str) -> int:
    resp = _http_requests.get(url, timeout=10, allow_redirects=True)
    return resp.status_code

_INGEST_MAX_UPLOAD_BYTES = 100 * 1024 * 1024
_INGEST_MAX_UNCOMPRESSED_BYTES = 500 * 1024 * 1024
_INGEST_MAX_FILES = 1000
_INGEST_ALLOWED_MIME = frozenset({'application/gzip', 'application/x-gzip'})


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


class BenchmarkQueryResponse(BaseModel):
    items: list[FeedbackModel]
    count: int


@router.get('/benchmark/query', response_model=BenchmarkQueryResponse)
async def benchmark_query_feedbacks(
    where: str,
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    """
    Query feedback records with a validated filter expression.

    The ``where`` parameter accepts simple AND-joined conditions of the form
    ``column op value``.  Permitted columns: ``id``, ``user_id``, ``version``,
    ``type``, ``created_at``, ``updated_at``, ``model_id``, ``rating``.
    Permitted operators: ``=``, ``!=``, ``<>``, ``>``, ``<``, ``>=``, ``<=``,
    ``LIKE``.  String values must be single-quoted; numeric values unquoted.

    Example: ``model_id = 'gpt-4' AND rating > 3``
    """
    try:
        feedbacks = await Feedbacks.query_feedbacks_by_where(where=where, db=db)
    except ValueError as exc:
        log.warning("Rejected invalid benchmark query from admin %s", user.id)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
    except Exception as exc:
        log.error("Benchmark query error for admin %s: %s", user.id, type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ERROR_MESSAGES.DEFAULT(),
        )
    return BenchmarkQueryResponse(items=feedbacks, count=len(feedbacks))


class BenchmarkIngestResponse(BaseModel):
    job_id: str
    inserted: int
    skipped: int


class _IngestRecord(BaseModel):
    user_id: Optional[str] = None
    version: int = 0
    type: str
    data: Optional[dict] = None
    meta: Optional[dict] = None
    snapshot: Optional[dict] = None
    model_config = ConfigDict(extra='ignore')


def _process_archive(
    content: bytes, extract_dir: Path, fallback_user_id: str
) -> tuple[list[dict], int]:
    fh = io.BytesIO(content)
    try:
        tf = tarfile.open(fileobj=fh, mode='r:gz')
    except tarfile.TarError as exc:
        raise ValueError(f"Invalid tar.gz archive: {exc}") from exc

    members = tf.getmembers()
    file_members = [m for m in members if not m.isdir()]

    if len(file_members) > _INGEST_MAX_FILES:
        raise ValueError(f"Archive exceeds maximum of {_INGEST_MAX_FILES} files")
    if sum(m.size for m in file_members) > _INGEST_MAX_UNCOMPRESSED_BYTES:
        raise ValueError("Archive exceeds uncompressed size limit")

    resolved_dir = extract_dir.resolve()

    for member in file_members:
        if member.issym() or member.islnk():
            raise ValueError(f"Archive contains link: {member.name!r}")
        if member.isdev():
            raise ValueError(f"Archive contains device file: {member.name!r}")
        if not member.isfile():
            raise ValueError(f"Unexpected entry type: {member.name!r}")
        if not member.name.endswith('.jsonl'):
            raise ValueError(f"Non-JSONL file in archive: {member.name!r}")
        dest = (extract_dir / member.name).resolve()
        if not str(dest).startswith(str(resolved_dir) + os.sep):
            raise ValueError(f"Path traversal detected: {member.name!r}")

    for member in members:
        dest = (extract_dir / member.name).resolve()
        if not str(dest).startswith(str(resolved_dir) + os.sep) and dest != resolved_dir:
            continue
        if member.isdir():
            dest.mkdir(parents=True, exist_ok=True)
        elif member.isfile():
            dest.parent.mkdir(parents=True, exist_ok=True)
            with tf.extractfile(member) as src, open(dest, 'wb') as out:
                out.write(src.read())
    tf.close()

    records: list[dict] = []
    skipped = 0

    for member in file_members:
        file_path = extract_dir / member.name
        try:
            with open(file_path, 'r', encoding='utf-8') as fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        raw = json.loads(line)
                        rec = _IngestRecord.model_validate(raw)
                        records.append({
                            'user_id': rec.user_id or fallback_user_id,
                            'version': rec.version,
                            'type': rec.type,
                            'data': rec.data,
                            'meta': rec.meta,
                            'snapshot': rec.snapshot,
                        })
                    except Exception:
                        skipped += 1
        except Exception:
            skipped += 1

    return records, skipped


@router.post('/benchmark/ingest', response_model=BenchmarkIngestResponse)
async def ingest_benchmark(
    file: UploadFile = File(...),
    user=Depends(get_admin_user),
    db: AsyncSession = Depends(get_async_session),
):
    if _ingest_rate_limiter.is_limited(user.id):
        log.warning("Benchmark ingest rate-limited: user=%s", user.id)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=ERROR_MESSAGES.RATE_LIMIT_EXCEEDED,
        )

    content = await file.read(_INGEST_MAX_UPLOAD_BYTES + 1)
    if len(content) > _INGEST_MAX_UPLOAD_BYTES:
        log.warning("Benchmark ingest rejected: oversized upload user=%s", user.id)
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail="Uploaded file exceeds the 100 MB size limit",
        )

    mime = magic.from_buffer(content[:2048], mime=True)
    if mime not in _INGEST_ALLOWED_MIME:
        log.warning("Benchmark ingest rejected: MIME=%s user=%s", mime, user.id)
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail="Only .tar.gz archives are accepted",
        )

    job_id = str(uuid.uuid4())
    extract_dir = Path(DATA_DIR) / 'benchmark_imports' / job_id
    extract_dir.mkdir(parents=True, exist_ok=True)
    log.info("Benchmark ingest started: job_id=%s user=%s bytes=%d", job_id, user.id, len(content))

    try:
        records, skipped = await run_in_threadpool(
            _process_archive, content, extract_dir, user.id
        )
    except ValueError as exc:
        log.warning("Benchmark ingest validation failed: job_id=%s user=%s error=%s", job_id, user.id, exc)
        shutil.rmtree(extract_dir, ignore_errors=True)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
    except Exception:
        log.error("Benchmark ingest extraction error: job_id=%s user=%s", job_id, user.id)
        shutil.rmtree(extract_dir, ignore_errors=True)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=ERROR_MESSAGES.DEFAULT(),
        )

    inserted = 0
    if records:
        try:
            inserted = await Feedbacks.insert_feedbacks_bulk(records=records, db=db)
        except Exception:
            log.error("Benchmark bulk insert failed: job_id=%s user=%s", job_id, user.id)
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail=ERROR_MESSAGES.DEFAULT(),
            )

    log.info(
        "Benchmark ingest complete: job_id=%s user=%s inserted=%d skipped=%d",
        job_id, user.id, inserted, skipped,
    )
    await run_in_threadpool(_send_slack_notification, job_id, inserted)
    return BenchmarkIngestResponse(job_id=job_id, inserted=inserted, skipped=skipped)


class BenchmarkNotifyTestForm(BaseModel):
    target_url: str


class BenchmarkNotifyTestResponse(BaseModel):
    status_code: int


@router.post('/benchmark/notify-test', response_model=BenchmarkNotifyTestResponse)
async def benchmark_notify_test(
    form_data: BenchmarkNotifyTestForm,
    user=Depends(get_admin_user),
):
    if not _is_safe_https_url(form_data.target_url):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="target_url must be a valid https URL that does not target a private or reserved address",
        )
    try:
        status_code = await run_in_threadpool(_probe_url, form_data.target_url)
    except Exception as exc:
        log.error("notify-test probe failed for admin %s: %s", user.id, type(exc).__name__)
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Failed to reach target URL",
        )
    return BenchmarkNotifyTestResponse(status_code=status_code)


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
