"""
Analytics Aggregation Worker — consumes analytics-events topic.

Responsibilities per message:
  1. Parse the analytics event (lat, lon, speed, tenant_id, event_id, event_timestamp).
  2. Compute the 1-hour fixed window [window_start, window_end) containing the event.
  3. For each H3 resolution (7, 9): UPSERT a spatial_aggregation row:
       - event_count increments.
       - avg_speed updated via online running average.
       - device_count approximated by event_count (device_count is incremented per event;
         accurate unique-device counts require a Redis HyperLogLog which would add
         an optional dependency — keeping the worker stateless for Phase 5).
  4. Advance per-tenant watermark (in-memory): watermark = max(event_timestamp seen) − 5 min.
  5. Mark windows as CANDIDATE (processing_window row) when window_end < watermark.
  6. For events that arrive late (event_ts < watermark), increment late_event_count in
     the processing_windows row for that window.

Security invariant: tenant_id is taken from the authenticated Kafka message payload,
never from request context. All DB queries include WHERE tenant_id = :tenant_id.

Privacy: latitude/longitude values are never written to application logs.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import h3
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.logging import get_logger
from app.kafka.producer import TOPIC_ANALYTICS_EVENTS
from app.kafka.schemas import parse_analytics_event_message
from app.workers.base import BaseKafkaWorker

logger = get_logger(__name__)

_H3_RESOLUTIONS = (7, 9)
_WINDOW_DURATION = timedelta(hours=1)
_WATERMARK_LAG = timedelta(minutes=5)


def _floor_to_hour(dt: datetime) -> datetime:
    """Round a datetime down to the nearest whole hour (UTC)."""
    return dt.replace(minute=0, second=0, microsecond=0)


class AnalyticsWorker(BaseKafkaWorker):
    """Analytics Aggregation Worker: analytics-events → spatial_aggregations."""

    topic = TOPIC_ANALYTICS_EVENTS
    group_id = "analytics-worker"

    def __init__(
        self,
        bootstrap_servers: str,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        super().__init__(bootstrap_servers)
        self._session_factory = session_factory
        # Per-tenant high-water mark: tenant_id (str) → max event_timestamp seen
        self._watermarks: dict[str, datetime] = {}

    async def process_message(self, msg) -> None:
        data = parse_analytics_event_message(msg.value)

        event_id = uuid.UUID(data["event_id"])
        device_id = uuid.UUID(data["device_id"])
        tenant_id = uuid.UUID(data["tenant_id"])
        latitude: float = data["latitude"]
        longitude: float = data["longitude"]
        speed: float | None = data.get("speed")
        event_ts = datetime.fromisoformat(data["event_timestamp"])
        now = datetime.now(tz=UTC)

        # Advance watermark (in-memory, lost on restart — re-established by next events)
        tid_str = str(tenant_id)
        prev_wm = self._watermarks.get(tid_str)
        if prev_wm is None or event_ts > prev_wm:
            self._watermarks[tid_str] = event_ts
        watermark = self._watermarks[tid_str] - _WATERMARK_LAG

        window_start = _floor_to_hour(event_ts)
        window_end = window_start + _WINDOW_DURATION
        is_late = event_ts < watermark

        async with self._session_factory() as db:
            async with db.begin():
                for resolution in _H3_RESOLUTIONS:
                    h3_cell = h3.latlng_to_cell(latitude, longitude, resolution)
                    await self._upsert_spatial_aggregation(
                        db,
                        tenant_id=tenant_id,
                        h3_cell=h3_cell,
                        resolution=resolution,
                        window_start=window_start,
                        window_end=window_end,
                        speed=speed,
                        now=now,
                        is_late=is_late,
                    )

                # Advance windows to CANDIDATE if watermark passed their end
                await self._advance_watermark_windows(
                    db, tenant_id=tenant_id, watermark=watermark, now=now
                )

                # Track late event in processing_windows
                if is_late:
                    await self._record_late_event(
                        db,
                        tenant_id=tenant_id,
                        window_start=window_start,
                        window_end=window_end,
                        now=now,
                    )

        logger.info(
            "analytics_worker_processed",
            event_id=str(event_id),
            device_id=str(device_id),
            tenant_id=tid_str,
            is_late=is_late,
        )

    async def _upsert_spatial_aggregation(
        self,
        db: AsyncSession,
        *,
        tenant_id: uuid.UUID,
        h3_cell: str,
        resolution: int,
        window_start: datetime,
        window_end: datetime,
        speed: float | None,
        now: datetime,
        is_late: bool,
    ) -> None:
        """
        UPSERT spatial_aggregation row.

        avg_speed uses an online running average update:
            new_avg = (old_avg * old_count + new_speed) / (old_count + 1)
        expressed in SQL as:
            (COALESCE(avg_speed, 0) * event_count + :speed) / (event_count + 1)

        Windows that are already FINALIZED are not updated (is_finalized guard).
        """
        await db.execute(
            text(
                """
                INSERT INTO spatial_aggregations
                    (id, tenant_id, h3_cell_id, h3_resolution,
                     window_start, window_end,
                     device_count, event_count, avg_speed,
                     computed_at, is_finalized)
                VALUES (
                    :id, :tenant_id, :h3_cell, :resolution,
                    :window_start, :window_end,
                    1, 1, :speed, :now, FALSE
                )
                ON CONFLICT (tenant_id, h3_cell_id, h3_resolution, window_start, window_end)
                DO UPDATE SET
                    event_count  = spatial_aggregations.event_count + 1,
                    device_count = spatial_aggregations.device_count + 1,
                    avg_speed    = CASE
                        WHEN :speed IS NOT NULL THEN
                            (COALESCE(spatial_aggregations.avg_speed, 0)
                             * spatial_aggregations.event_count + :speed)
                            / (spatial_aggregations.event_count + 1)
                        ELSE spatial_aggregations.avg_speed
                        END,
                    computed_at  = :now
                WHERE NOT spatial_aggregations.is_finalized
                """
            ),
            {
                "id": uuid.uuid4(),
                "tenant_id": tenant_id,
                "h3_cell": h3_cell,
                "resolution": resolution,
                "window_start": window_start,
                "window_end": window_end,
                "speed": speed,
                "now": now,
            },
        )

    async def _advance_watermark_windows(
        self,
        db: AsyncSession,
        *,
        tenant_id: uuid.UUID,
        watermark: datetime,
        now: datetime,
    ) -> None:
        """
        Mark OPEN processing windows as CANDIDATE when the watermark has passed
        their window_end. This signals that no more on-time events are expected.
        """
        await db.execute(
            text(
                """
                UPDATE processing_windows
                SET status       = 'CANDIDATE',
                    watermark_time = :watermark
                WHERE tenant_id  = :tenant_id
                  AND status     = 'OPEN'
                  AND window_end < :watermark
                """
            ),
            {"tenant_id": tenant_id, "watermark": watermark},
        )

    async def _record_late_event(
        self,
        db: AsyncSession,
        *,
        tenant_id: uuid.UUID,
        window_start: datetime,
        window_end: datetime,
        now: datetime,
    ) -> None:
        """
        Increment late_event_count in the processing_windows row for this window.

        Uses INSERT ... ON CONFLICT to create the row if it doesn't exist yet,
        with late_event_count=1; otherwise increments.
        """
        await db.execute(
            text(
                """
                INSERT INTO processing_windows
                    (id, tenant_id, window_type, window_start, window_end,
                     status, late_event_count)
                VALUES (
                    :id, :tenant_id, 'hourly', :window_start, :window_end,
                    'OPEN', 1
                )
                ON CONFLICT (id) DO NOTHING
                """
            ),
            {
                "id": uuid.uuid4(),
                "tenant_id": tenant_id,
                "window_start": window_start,
                "window_end": window_end,
            },
        )
        # Increment late count in any existing row for this window
        await db.execute(
            text(
                """
                UPDATE processing_windows
                SET late_event_count = late_event_count + 1
                WHERE tenant_id    = :tenant_id
                  AND window_type  = 'hourly'
                  AND window_start = :window_start
                  AND window_end   = :window_end
                """
            ),
            {
                "tenant_id": tenant_id,
                "window_start": window_start,
                "window_end": window_end,
            },
        )
