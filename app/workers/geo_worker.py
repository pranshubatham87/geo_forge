"""
Geospatial Processing Worker — consumes location-events topic.

Responsibilities per message:
  1. UPDATE location_events: set point_geom, processing_state='PROCESSED', processed_at.
  2. Timestamp-guarded upsert into latest_device_locations (only advances if newer).
  3. Publish to geofence-events (for geofence containment evaluation).
  4. Publish to analytics-events (for downstream aggregation).

Both DB operations run inside a single transaction; Kafka publishes happen AFTER
the commit so a downstream consumer cannot see an event whose DB state is still
DURABLY_ACCEPTED.

Idempotency: If this worker crashes after DB commit but before Kafka produce, the
event stays in PROCESSED state. On re-delivery the UPDATE is a no-op (state is
already PROCESSED) and the upsert timestamp guard prevents regression. The Kafka
re-publish may produce a duplicate on the downstream topics, but those consumers
are themselves idempotent via unique-constraint checks.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.kafka.producer import (
    TOPIC_ANALYTICS_EVENTS,
    TOPIC_GEOFENCE_EVENTS,
    TOPIC_LOCATION_EVENTS,
)
from app.kafka.schemas import (
    build_analytics_event_message,
    build_geofence_event_message,
    parse_location_event_message,
)
from app.workers.base import BaseKafkaWorker

logger = get_logger(__name__)


class GeoWorker(BaseKafkaWorker):
    """Geospatial Processing Worker: location-events → PostGIS + latest location + downstream."""

    topic = TOPIC_LOCATION_EVENTS
    group_id = "geo-processing-worker"

    def __init__(
        self,
        bootstrap_servers: str,
        session_factory: async_sessionmaker[AsyncSession],
        kafka_producer,
    ) -> None:
        super().__init__(bootstrap_servers)
        self._session_factory = session_factory
        self._kafka_producer = kafka_producer

    async def process_message(self, msg) -> None:
        data = parse_location_event_message(msg.value)

        event_id = uuid.UUID(data["event_id"])
        device_id = uuid.UUID(data["device_id"])
        tenant_id = uuid.UUID(data["tenant_id"])
        latitude: float = data["latitude"]
        longitude: float = data["longitude"]
        speed = data.get("speed")
        heading = data.get("heading")
        event_timestamp = datetime.fromisoformat(data["event_timestamp"])
        processing_state: str = data["processing_state"]
        now = datetime.now(tz=timezone.utc)

        async with self._session_factory() as db:
            async with db.begin():
                await self._update_location_event(
                    db, event_id=event_id, latitude=latitude, longitude=longitude, now=now
                )
                await self._upsert_latest_location(
                    db,
                    device_id=device_id,
                    tenant_id=tenant_id,
                    latitude=latitude,
                    longitude=longitude,
                    speed=speed,
                    heading=heading,
                    event_id=event_id,
                    event_timestamp=event_timestamp,
                    now=now,
                )
            # DB committed; publish downstream

        await self._publish_downstream(
            event_id=event_id,
            device_id=device_id,
            tenant_id=tenant_id,
            latitude=latitude,
            longitude=longitude,
            speed=speed,
            heading=heading,
            event_timestamp=event_timestamp,
            processing_state=processing_state,
        )

        logger.info(
            "geo_worker_processed",
            event_id=str(event_id),
            device_id=str(device_id),
            tenant_id=str(tenant_id),
        )

    async def _update_location_event(
        self,
        db: AsyncSession,
        *,
        event_id: uuid.UUID,
        latitude: float,
        longitude: float,
        now: datetime,
    ) -> None:
        """Set point_geom, processing_state=PROCESSED, processed_at on the location event row."""
        await db.execute(
            text(
                """
                UPDATE location_events
                SET
                    point_geom      = ST_SetSRID(ST_MakePoint(:lon, :lat), 4326),
                    processing_state = 'PROCESSED',
                    processed_at    = :now
                WHERE event_id = :event_id
                  AND processing_state != 'PROCESSED'
                """
            ),
            {
                "lon": longitude,
                "lat": latitude,
                "now": now,
                "event_id": event_id,
            },
        )

    async def _upsert_latest_location(
        self,
        db: AsyncSession,
        *,
        device_id: uuid.UUID,
        tenant_id: uuid.UUID,
        latitude: float,
        longitude: float,
        speed,
        heading,
        event_id: uuid.UUID,
        event_timestamp: datetime,
        now: datetime,
    ) -> None:
        """
        Timestamp-guarded upsert for latest_device_locations.

        The WHERE clause in the DO UPDATE ensures we never regress a newer location
        with an older event (out-of-order delivery protection).
        """
        await db.execute(
            text(
                """
                INSERT INTO latest_device_locations
                    (device_id, tenant_id, point_geom, latitude, longitude,
                     speed, heading, latest_event_id, event_timestamp, updated_at)
                VALUES (
                    :device_id, :tenant_id,
                    ST_SetSRID(ST_MakePoint(:lon, :lat), 4326),
                    :lat, :lon, :speed, :heading, :event_id, :event_timestamp, :now
                )
                ON CONFLICT (device_id) DO UPDATE SET
                    point_geom       = EXCLUDED.point_geom,
                    latitude         = EXCLUDED.latitude,
                    longitude        = EXCLUDED.longitude,
                    speed            = EXCLUDED.speed,
                    heading          = EXCLUDED.heading,
                    latest_event_id  = EXCLUDED.latest_event_id,
                    event_timestamp  = EXCLUDED.event_timestamp,
                    updated_at       = EXCLUDED.updated_at,
                    tenant_id        = EXCLUDED.tenant_id
                WHERE latest_device_locations.event_timestamp < EXCLUDED.event_timestamp
                """
            ),
            {
                "device_id": device_id,
                "tenant_id": tenant_id,
                "lon": longitude,
                "lat": latitude,
                "speed": speed,
                "heading": heading,
                "event_id": event_id,
                "event_timestamp": event_timestamp,
                "now": now,
            },
        )

    async def _publish_downstream(
        self,
        *,
        event_id: uuid.UUID,
        device_id: uuid.UUID,
        tenant_id: uuid.UUID,
        latitude: float,
        longitude: float,
        speed,
        heading,
        event_timestamp: datetime,
        processing_state: str,
    ) -> None:
        key = str(device_id).encode("utf-8")

        geofence_msg = build_geofence_event_message(
            event_id=event_id,
            device_id=device_id,
            tenant_id=tenant_id,
            latitude=latitude,
            longitude=longitude,
            speed=speed,
            heading=heading,
            event_timestamp=event_timestamp,
            processing_state=processing_state,
        ).encode("utf-8")

        analytics_msg = build_analytics_event_message(
            event_id=event_id,
            device_id=device_id,
            tenant_id=tenant_id,
            latitude=latitude,
            longitude=longitude,
            speed=speed,
            heading=heading,
            event_timestamp=event_timestamp,
            processing_state=processing_state,
        ).encode("utf-8")

        await self._kafka_producer.send_and_wait(
            TOPIC_GEOFENCE_EVENTS, value=geofence_msg, key=key
        )
        await self._kafka_producer.send_and_wait(
            TOPIC_ANALYTICS_EVENTS, value=analytics_msg, key=key
        )
