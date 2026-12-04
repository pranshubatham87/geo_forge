"""
Event ingestion endpoint.

POST /v1/events/batch — submit a batch of location events (write role required)
"""

from __future__ import annotations

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies.auth import get_current_user, require_role
from app.api.schemas.event import BatchIngestRequest, BatchIngestResponse
from app.database.redis import get_redis
from app.database.session import get_db
from app.kafka.producer import AIOKafkaProducer, get_kafka_producer
from app.models.user import User
from app.services.event_ingestion import commit_batch, ingest_batch

router = APIRouter(prefix="/v1/events", tags=["events"])


@router.post(
    "/batch",
    response_model=BatchIngestResponse,
    status_code=202,
    dependencies=[Depends(require_role("write"))],
    summary="Ingest a batch of location events",
    description=(
        "Accepts 1–1000 location events per batch. "
        "Returns per-event status (accepted, duplicate, rejected, too_late). "
        "Rate limited to MAX_EVENTS_PER_MINUTE_PER_TENANT events per minute."
    ),
)
async def batch_ingest_endpoint(
    request: BatchIngestRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis=Depends(get_redis),
    kafka_producer: AIOKafkaProducer = Depends(get_kafka_producer),
) -> BatchIngestResponse:
    response = await ingest_batch(
        request=request,
        current_user=current_user,
        db=db,
        redis=redis,
        kafka_producer=kafka_producer,
    )
    # Commit all flushed rows in one transaction after all events are processed
    await commit_batch(db)
    return response
