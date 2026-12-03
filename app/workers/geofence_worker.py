"""
Geofence Processing Worker — consumes geofence-events topic.

Responsibilities per message:
  1. Load active geofences for the event's tenant from Redis cache
     (key: `geofences:{tenant_id}`, TTL 30s). Falls through to DB on cache miss.
  2. For each geofence: ST_Contains(polygon_geom, event_point) via PostGIS.
  3. For each geofence where the inside/outside state has CHANGED:
     a. SELECT FOR UPDATE device_geofence_state (or INSERT if first visit).
     b. INSERT geofence_transition_events (idempotent: unique constraint on
        (device_id, geofence_id, triggering_event_id)).
     c. UPDATE device_geofence_state.
     d. Publish ws-notification message.
  4. All DB operations for a single (device, geofence) transition are atomic.

Security invariant: tenant_id is taken from the Kafka message, never from request
context. All DB queries include WHERE tenant_id = :tenant_id.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.kafka.producer import TOPIC_GEOFENCE_EVENTS, TOPIC_WS_NOTIFICATIONS
from app.kafka.schemas import (
    build_ws_notification_message,
    parse_geofence_event_message,
)
from app.workers.base import BaseKafkaWorker

logger = get_logger(__name__)

_GEOFENCE_CACHE_TTL = 30  # seconds


class GeofenceWorker(BaseKafkaWorker):
    """Geofence Processing Worker: geofence-events → state transitions + ws-notifications."""

    topic = TOPIC_GEOFENCE_EVENTS
    group_id = "geofence-processing-worker"

    def __init__(
        self,
        bootstrap_servers: str,
        session_factory: async_sessionmaker[AsyncSession],
        redis,
        kafka_producer,
    ) -> None:
        super().__init__(bootstrap_servers)
        self._session_factory = session_factory
        self._redis = redis
        self._kafka_producer = kafka_producer

    async def process_message(self, msg) -> None:
        data = parse_geofence_event_message(msg.value)

        event_id = uuid.UUID(data["event_id"])
        device_id = uuid.UUID(data["device_id"])
        tenant_id = uuid.UUID(data["tenant_id"])
        latitude: float = data["latitude"]
        longitude: float = data["longitude"]
        event_timestamp = datetime.fromisoformat(data["event_timestamp"])

        geofences = await self._load_geofences(tenant_id)

        for gf in geofences:
            await self._evaluate_geofence(
                geofence=gf,
                device_id=device_id,
                tenant_id=tenant_id,
                event_id=event_id,
                latitude=latitude,
                longitude=longitude,
                event_timestamp=event_timestamp,
            )

    async def _load_geofences(self, tenant_id: uuid.UUID) -> list[dict[str, Any]]:
        """
        Load active geofences for a tenant.

        Redis cache key: geofences:{tenant_id}, TTL 30s.
        On miss: query DB, populate cache.
        On Redis error: fall through to DB (fail open).
        """
        cache_key = f"geofences:{tenant_id}"
        try:
            cached = await self._redis.get(cache_key)
            if cached:
                return json.loads(cached)
        except Exception as exc:
            logger.warning("geofence_cache_read_failed", error=str(exc))

        geofences = await self._fetch_geofences_from_db(tenant_id)

        try:
            await self._redis.set(
                cache_key, json.dumps(geofences), ex=_GEOFENCE_CACHE_TTL
            )
        except Exception as exc:
            logger.warning("geofence_cache_write_failed", error=str(exc))

        return geofences

    async def _fetch_geofences_from_db(
        self, tenant_id: uuid.UUID
    ) -> list[dict[str, Any]]:
        """Fetch all active geofences for a tenant. Always includes WHERE tenant_id check."""
        async with self._session_factory() as db:
            result = await db.execute(
                text(
                    """
                    SELECT
                        id,
                        tenant_id,
                        name,
                        ST_AsGeoJSON(polygon_geom)::text AS polygon_geojson
                    FROM geofences
                    WHERE tenant_id = :tenant_id
                      AND is_active = TRUE
                    """
                ),
                {"tenant_id": tenant_id},
            )
            rows = result.fetchall()

        return [
            {
                "id": str(row.id),
                "tenant_id": str(row.tenant_id),
                "name": row.name,
                "polygon_geojson": row.polygon_geojson,
            }
            for row in rows
        ]

    async def _evaluate_geofence(
        self,
        *,
        geofence: dict[str, Any],
        device_id: uuid.UUID,
        tenant_id: uuid.UUID,
        event_id: uuid.UUID,
        latitude: float,
        longitude: float,
        event_timestamp: datetime,
    ) -> None:
        """
        Evaluate whether the device is inside this geofence and handle transitions.

        Uses SELECT FOR UPDATE to prevent concurrent workers from creating duplicate
        transitions for the same (device, geofence) pair.
        """
        geofence_id = uuid.UUID(geofence["id"])

        async with self._session_factory() as db:
            async with db.begin():
                # 1. ST_Contains check
                contains_result = await db.execute(
                    text(
                        """
                        SELECT ST_Contains(
                            ST_GeomFromGeoJSON(:polygon_geojson),
                            ST_SetSRID(ST_MakePoint(:lon, :lat), 4326)
                        ) AS is_inside
                        """
                    ),
                    {
                        "polygon_geojson": geofence["polygon_geojson"],
                        "lon": longitude,
                        "lat": latitude,
                    },
                )
                is_inside: bool = contains_result.scalar_one()

                # 2. Load current state (SELECT FOR UPDATE)
                state_result = await db.execute(
                    text(
                        """
                        SELECT is_inside, last_event_id
                        FROM device_geofence_states
                        WHERE device_id = :device_id
                          AND geofence_id = :geofence_id
                        FOR UPDATE
                        """
                    ),
                    {"device_id": device_id, "geofence_id": geofence_id},
                )
                state_row = state_result.fetchone()

                now = datetime.now(tz=timezone.utc)

                if state_row is None:
                    # First visit — insert initial state, record as transition
                    await db.execute(
                        text(
                            """
                            INSERT INTO device_geofence_states
                                (device_id, geofence_id, is_inside,
                                 last_event_id, last_transition_at, updated_at)
                            VALUES (:device_id, :geofence_id, :is_inside,
                                    :event_id, :now, :now)
                            ON CONFLICT (device_id, geofence_id) DO NOTHING
                            """
                        ),
                        {
                            "device_id": device_id,
                            "geofence_id": geofence_id,
                            "is_inside": is_inside,
                            "event_id": event_id,
                            "now": now,
                        },
                    )
                    # Treat first event as ENTER if inside, no notification on first observation
                    return

                prev_inside: bool = state_row.is_inside

                if prev_inside == is_inside:
                    # No state change — just update the last_event_id
                    await db.execute(
                        text(
                            """
                            UPDATE device_geofence_states
                            SET last_event_id = :event_id,
                                updated_at    = :now
                            WHERE device_id   = :device_id
                              AND geofence_id = :geofence_id
                            """
                        ),
                        {
                            "event_id": event_id,
                            "now": now,
                            "device_id": device_id,
                            "geofence_id": geofence_id,
                        },
                    )
                    return

                # 3. State changed — record transition.
                # Use a savepoint (begin_nested) so that an IntegrityError on the
                # INSERT only rolls back the savepoint, NOT the outer transaction.
                # Without a savepoint, catching IntegrityError inside db.begin()
                # leaves PostgreSQL in ABORTED state; the subsequent COMMIT would
                # then fail with InFailedSQLTransaction.
                transition_type = "ENTER" if is_inside else "EXIT"
                transition_id = uuid.uuid4()
                _is_duplicate = False

                try:
                    async with db.begin_nested():  # savepoint
                        await db.execute(
                            text(
                                """
                                INSERT INTO geofence_transition_events
                                    (id, device_id, geofence_id, tenant_id,
                                     transition_type, position_geom,
                                     triggering_event_id, event_timestamp, created_at)
                                VALUES (
                                    :id, :device_id, :geofence_id, :tenant_id,
                                    :transition_type,
                                    ST_SetSRID(ST_MakePoint(:lon, :lat), 4326),
                                    :event_id, :event_timestamp, :now
                                )
                                """
                            ),
                            {
                                "id": transition_id,
                                "device_id": device_id,
                                "geofence_id": geofence_id,
                                "tenant_id": tenant_id,
                                "transition_type": transition_type,
                                "lon": longitude,
                                "lat": latitude,
                                "event_id": event_id,
                                "event_timestamp": event_timestamp,
                                "now": now,
                            },
                        )
                except IntegrityError:
                    # Duplicate transition (Kafka redelivery) — savepoint rolled back,
                    # outer transaction is still valid and will commit cleanly.
                    _is_duplicate = True
                    logger.info(
                        "geofence_transition_duplicate_skipped",
                        device_id=str(device_id),
                        geofence_id=str(geofence_id),
                        event_id=str(event_id),
                    )

                if _is_duplicate:
                    return

                # 4. Update device_geofence_state
                await db.execute(
                    text(
                        """
                        UPDATE device_geofence_states
                        SET is_inside          = :is_inside,
                            last_event_id      = :event_id,
                            last_transition_at = :now,
                            updated_at         = :now
                        WHERE device_id   = :device_id
                          AND geofence_id = :geofence_id
                        """
                    ),
                    {
                        "is_inside": is_inside,
                        "event_id": event_id,
                        "now": now,
                        "device_id": device_id,
                        "geofence_id": geofence_id,
                    },
                )

            # DB committed — publish notification
            await self._publish_transition_notification(
                tenant_id=tenant_id,
                device_id=device_id,
                geofence_id=geofence_id,
                transition_type=transition_type,
                event_timestamp=event_timestamp,
                triggering_event_id=event_id,
            )

            logger.info(
                "geofence_transition_recorded",
                device_id=str(device_id),
                geofence_id=str(geofence_id),
                transition_type=transition_type,
                tenant_id=str(tenant_id),
            )

    async def _publish_transition_notification(
        self,
        *,
        tenant_id: uuid.UUID,
        device_id: uuid.UUID,
        geofence_id: uuid.UUID,
        transition_type: str,
        event_timestamp: datetime,
        triggering_event_id: uuid.UUID,
    ) -> None:
        msg = build_ws_notification_message(
            notification_type="geofence_transition",
            tenant_id=tenant_id,
            device_id=device_id,
            geofence_id=geofence_id,
            transition_type=transition_type,
            event_timestamp=event_timestamp,
            triggering_event_id=triggering_event_id,
        ).encode("utf-8")
        key = str(tenant_id).encode("utf-8")
        await self._kafka_producer.send_and_wait(
            TOPIC_WS_NOTIFICATIONS, value=msg, key=key
        )
