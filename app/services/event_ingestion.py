"""
Batch event ingestion orchestration.

Event lifecycle per event:
  RECEIVED → validation → VALIDATED
           → Redis dedup  → DUPLICATE (stop)
           → rate limit   → REJECTED (429, stop)
           → Kafka produce → DURABLY_ACCEPTED
           → DB insert     → DURABLY_ACCEPTED (persisted)

Late events (older than ALLOWED_LATENESS_SECONDS but within MAX_LATENESS_SECONDS)
are accepted and marked LATE — they reach Kafka but may not update analytical windows.

TOO_LATE events (older than MAX_LATENESS_SECONDS) are rejected immediately.

Security invariants:
  - Device ownership is verified before ingestion (tenant_id from JWT, never from request body).
  - Device lookup includes WHERE tenant_id = :tenant_id.
  - Raw coordinates are never written to logs (censor processor handles that).
"""
from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.event import (
    BatchIngestRequest,
    BatchIngestResponse,
    EventIngestResult,
    LocationEventSchema,
)
from app.core.config import get_settings
from app.core.logging import get_logger
from app.kafka.producer import TOPIC_LOCATION_EVENTS
from app.kafka.schemas import build_location_event_message
from app.models.device import Device
from app.models.location_event import LocationEvent
from app.models.user import User
from app.services.rate_limiter import check_and_increment_rate_limit

logger = get_logger(__name__)

# Redis dedup key TTL — keep for slightly longer than MAX_LATENESS_SECONDS to cover
# the full lateness window plus a margin.
_DEDUP_TTL_SECONDS = 600


def _dedup_key(event_id: uuid.UUID) -> str:
    return f"event_dedup:{event_id}"


async def _check_redis_dedup(redis: Redis, event_id: uuid.UUID) -> bool:
    """
    Atomic deduplication via Redis SETNX.

    Returns True if this event_id is new (not seen before).
    Returns False if it was already seen (duplicate).

    Fail open: if Redis is unavailable, returns True (allow through; PG constraint catches dupes).
    """
    from redis.exceptions import RedisError
    key = _dedup_key(event_id)
    try:
        inserted = await redis.set(key, "1", ex=_DEDUP_TTL_SECONDS, nx=True)
        return inserted is True
    except RedisError as exc:
        logger.warning(
            "dedup_redis_error",
            event_id=str(event_id),
            error=str(exc),
        )
        return True  # Fail open — PG unique constraint is the durable dedup layer


async def _get_owned_device_ids(
    device_ids: set[uuid.UUID],
    tenant_id: uuid.UUID,
    db: AsyncSession,
) -> set[uuid.UUID]:
    """
    Return the subset of device_ids that belong to this tenant.
    Never trusts client-supplied device_id as proof of ownership.
    """
    if not device_ids:
        return set()
    result = await db.execute(
        select(Device.id)
        .where(Device.id.in_(device_ids))
        .where(Device.tenant_id == tenant_id)
        .where(Device.status == "active")
    )
    return {row[0] for row in result}


async def ingest_batch(
    request: BatchIngestRequest,
    current_user: User,
    db: AsyncSession,
    redis: Redis,
    kafka_producer: AIOKafkaProducer,  # injected; passed through to avoid global state in tests
) -> BatchIngestResponse:
    """
    Process a batch of location events.

    Steps:
    1. Rate-limit check for the entire batch before any per-event work.
    2. Resolve which device_ids in the batch are owned by this tenant (single DB query).
    3. Per event:
       a. Classify lateness.
       b. Reject events for unowned devices.
       c. Redis SETNX deduplication.
       d. Produce to Kafka (send_and_wait — durable acceptance boundary).
       e. Insert LocationEvent row.
       f. On PG unique constraint violation → downgrade to DUPLICATE.
    4. Return BatchIngestResponse with counts.
    """
    settings = get_settings()
    tenant_id = current_user.tenant_id
    batch_id = uuid.uuid4()
    now = datetime.now(tz=timezone.utc)

    # 1. Rate limit: charge the whole batch up front
    await check_and_increment_rate_limit(
        redis=redis,
        tenant_id=str(tenant_id),
        increment_by=len(request.events),
    )

    # 2. Resolve device ownership in a single query
    all_device_ids = {e.device_id for e in request.events}
    owned_device_ids = await _get_owned_device_ids(all_device_ids, tenant_id, db)

    results: list[EventIngestResult] = []
    accepted = 0
    rejected = 0
    duplicate = 0
    late = 0
    too_late = 0

    for event in request.events:
        result = await _process_single_event(
            event=event,
            tenant_id=tenant_id,
            owned_device_ids=owned_device_ids,
            now=now,
            settings=settings,
            db=db,
            redis=redis,
            kafka_producer=kafka_producer,
        )
        results.append(result)

        if result.status == "accepted":
            # Check if late flag should be counted separately
            accepted += 1
            # Check lateness: event accepted but late
            age_seconds = (now - event.event_timestamp).total_seconds()
            if age_seconds > settings.ALLOWED_LATENESS_SECONDS:
                late += 1
        elif result.status == "duplicate":
            duplicate += 1
        elif result.status == "too_late":
            too_late += 1
        else:  # rejected
            rejected += 1

    total = len(request.events)
    if accepted == total:
        batch_status = "accepted"
    elif accepted == 0:
        batch_status = "rejected"
    else:
        batch_status = "partial"

    logger.info(
        "batch_ingested",
        batch_id=str(batch_id),
        tenant_id=str(tenant_id),
        total=total,
        accepted=accepted,
        rejected=rejected,
        duplicate=duplicate,
        late=late,
        too_late=too_late,
    )

    return BatchIngestResponse(
        batch_id=batch_id,
        accepted=accepted,
        rejected=rejected,
        duplicate=duplicate,
        late=late,
        too_late=too_late,
        status=batch_status,
        results=results,
    )


async def _process_single_event(
    event: LocationEventSchema,
    tenant_id: uuid.UUID,
    owned_device_ids: set[uuid.UUID],
    now: datetime,
    settings,
    db: AsyncSession,
    redis: Redis,
    kafka_producer: AIOKafkaProducer,
) -> EventIngestResult:
    """Process one event within the batch. Returns its EventIngestResult."""

    # a. Classify lateness
    age_seconds = (now - event.event_timestamp).total_seconds()

    if age_seconds > settings.MAX_LATENESS_SECONDS:
        return EventIngestResult(
            event_id=event.event_id,
            status="too_late",
            reason=(
                f"Event is {age_seconds:.0f}s old, "
                f"which exceeds the maximum of {settings.MAX_LATENESS_SECONDS}s."
            ),
        )

    is_late = age_seconds > settings.ALLOWED_LATENESS_SECONDS
    processing_state = "LATE" if is_late else "DURABLY_ACCEPTED"

    # b. Device ownership check
    if event.device_id not in owned_device_ids:
        return EventIngestResult(
            event_id=event.event_id,
            status="rejected",
            reason="Device not found or not owned by this tenant.",
        )

    # c. Redis SETNX dedup
    is_new = await _check_redis_dedup(redis, event.event_id)
    if not is_new:
        return EventIngestResult(
            event_id=event.event_id,
            status="duplicate",
            reason="Duplicate event_id.",
        )

    ingested_at = now

    # d. Produce to Kafka — durable acceptance boundary
    message = build_location_event_message(
        event_id=event.event_id,
        device_id=event.device_id,
        tenant_id=tenant_id,
        latitude=event.latitude,
        longitude=event.longitude,
        speed=event.speed,
        heading=event.heading,
        event_timestamp=event.event_timestamp,
        ingested_at=ingested_at,
        processing_state=processing_state,
    )

    kafka_partition: Optional[int] = None
    kafka_offset: Optional[int] = None

    # d. Produce to Kafka via the injected producer — durable acceptance boundary.
    # Using kafka_producer directly (not the module-level produce()) so the caller
    # can inject a mock in tests without relying on the global singleton.
    encoded_key = str(event.device_id).encode("utf-8")
    encoded_value = message.encode("utf-8")

    try:
        record_metadata = await kafka_producer.send_and_wait(
            TOPIC_LOCATION_EVENTS,
            value=encoded_value,
            key=encoded_key,
        )
        kafka_partition = record_metadata.partition
        kafka_offset = record_metadata.offset
    except (KafkaError, Exception) as exc:
        logger.error(
            "kafka_produce_failed",
            event_id=str(event.event_id),
            device_id=str(event.device_id),
            error=str(exc),
        )
        # Kafka produce failed — event NOT durably accepted.
        # Roll back the Redis dedup key so a client retry can succeed.
        try:
            from redis.exceptions import RedisError
            await redis.delete(_dedup_key(event.event_id))
        except Exception:
            pass
        return EventIngestResult(
            event_id=event.event_id,
            status="rejected",
            reason="Failed to publish event to the processing pipeline. Please retry.",
        )

    # e. Insert LocationEvent row using a savepoint so an IntegrityError on this
    # event does not roll back the entire batch transaction.
    location_event = LocationEvent(
        id=uuid.uuid4(),
        event_id=event.event_id,
        device_id=event.device_id,
        tenant_id=tenant_id,
        latitude=event.latitude,
        longitude=event.longitude,
        speed=event.speed,
        heading=event.heading,
        event_timestamp=event.event_timestamp,
        processing_state=processing_state,
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset,
    )

    try:
        # Savepoint — only this event's work is rolled back on IntegrityError.
        # Previously-flushed events in the same batch remain intact.
        async with db.begin_nested():
            db.add(location_event)
            await db.flush()
    except IntegrityError:
        # f. PG unique constraint caught a duplicate that slipped past Redis.
        return EventIngestResult(
            event_id=event.event_id,
            status="duplicate",
            reason="Duplicate event_id.",
        )

    return EventIngestResult(
        event_id=event.event_id,
        status="accepted",
        reason=None,
    )


async def commit_batch(db: AsyncSession) -> None:
    """Commit all flushed events in one transaction."""
    await db.commit()
