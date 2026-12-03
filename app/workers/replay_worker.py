"""
Replay Worker — asyncio background task that processes replay jobs.

Design:
  - Polls the DB every POLL_INTERVAL seconds for PENDING replay jobs.
  - Processes one job at a time (FIFO by created_at).
  - Writes H3 aggregations to replay_spatial_aggregations ONLY — never to the
    live spatial_aggregations table. This invariant prevents replay from
    corrupting live analytics.
  - Checkpoints every CHECKPOINT_EVERY events so a crashed worker can resume
    from where it left off (using last_checkpoint_event_id as a cursor).
  - detect_stuck_jobs marks RUNNING jobs that haven't checkpointed within
    STUCK_JOB_TIMEOUT_SECONDS as INTERRUPTED, enabling safe re-trigger.

Privacy: latitude/longitude values are never written to application logs.
Security: tenant_id is taken from the replay_jobs row, never from external input.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import h3
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.core.logging import get_logger

logger = get_logger(__name__)

_POLL_INTERVAL = 5.0
_CHECKPOINT_EVERY = 100
_BATCH_SIZE = 1000
_H3_RESOLUTIONS = (7, 9)


def _floor_to_hour(dt: datetime) -> datetime:
    return dt.replace(minute=0, second=0, microsecond=0)


class ReplayWorker:
    """Asyncio background task: polls for PENDING replay jobs and processes them."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._task: asyncio.Task | None = None
        self._running = True

    async def start(self) -> None:
        self._task = asyncio.create_task(self._run_loop(), name="replay-worker-loop")
        logger.info("replay_worker_started")

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("replay_worker_stopped")

    async def _run_loop(self) -> None:
        while self._running:
            try:
                await self._process_pending_jobs()
                await self._detect_stuck_jobs()
                await asyncio.sleep(_POLL_INTERVAL)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("replay_worker_poll_error", error=str(exc), exc_info=True)
                await asyncio.sleep(_POLL_INTERVAL)

    async def _process_pending_jobs(self) -> None:
        """Pick up the oldest PENDING job and run it."""
        async with self._session_factory() as db:
            result = await db.execute(
                text(
                    """
                    SELECT id, tenant_id, source_start, source_end, stream_id,
                           last_checkpoint_event_id
                    FROM replay_jobs
                    WHERE status = 'PENDING'
                    ORDER BY created_at ASC
                    LIMIT 1
                    """
                )
            )
            row = result.fetchone()

        if row is None:
            return

        await self._run_job(
            job_id=row.id,
            tenant_id=row.tenant_id,
            source_start=row.source_start,
            source_end=row.source_end,
            stream_id=row.stream_id,
            resume_after_event_id=row.last_checkpoint_event_id,
        )

    async def _run_job(
        self,
        *,
        job_id: uuid.UUID,
        tenant_id: uuid.UUID,
        source_start: datetime,
        source_end: datetime,
        stream_id: str,
        resume_after_event_id: Optional[uuid.UUID],
    ) -> None:
        """
        Execute a replay job end-to-end.

        1. Mark RUNNING.
        2. Count total matching events.
        3. Process in batches, checkpointing every CHECKPOINT_EVERY events.
        4. Mark COMPLETED on success, FAILED on error.
        """
        now = datetime.now(tz=timezone.utc)
        logger.info(
            "replay_job_starting",
            job_id=str(job_id),
            tenant_id=str(tenant_id),
            stream_id=stream_id,
        )

        try:
            async with self._session_factory() as db:
                async with db.begin():
                    await db.execute(
                        text(
                            """
                            UPDATE replay_jobs
                            SET status     = 'RUNNING',
                                started_at = :now
                            WHERE id = :job_id
                              AND status = 'PENDING'
                            """
                        ),
                        {"now": now, "job_id": job_id},
                    )

                    count_result = await db.execute(
                        text(
                            """
                            SELECT COUNT(*) AS total
                            FROM location_events
                            WHERE tenant_id       = :tenant_id
                              AND processing_state = 'PROCESSED'
                              AND event_timestamp >= :source_start
                              AND event_timestamp <  :source_end
                            """
                        ),
                        {
                            "tenant_id": tenant_id,
                            "source_start": source_start,
                            "source_end": source_end,
                        },
                    )
                    total_events = count_result.scalar_one()

                    await db.execute(
                        text(
                            "UPDATE replay_jobs SET events_total = :total WHERE id = :job_id"
                        ),
                        {"total": total_events, "job_id": job_id},
                    )

            processed = 0
            last_event_id = resume_after_event_id

            while self._running:
                # Fetch next batch, using (event_timestamp, event_id) cursor for restartability
                async with self._session_factory() as db:
                    if last_event_id is None:
                        result = await db.execute(
                            text(
                                """
                                SELECT event_id, latitude, longitude, speed, event_timestamp
                                FROM location_events
                                WHERE tenant_id       = :tenant_id
                                  AND processing_state = 'PROCESSED'
                                  AND event_timestamp >= :source_start
                                  AND event_timestamp <  :source_end
                                ORDER BY event_timestamp ASC, event_id ASC
                                LIMIT :batch_size
                                """
                            ),
                            {
                                "tenant_id": tenant_id,
                                "source_start": source_start,
                                "source_end": source_end,
                                "batch_size": _BATCH_SIZE,
                            },
                        )
                    else:
                        # Resume: skip to events after the checkpoint
                        resume_result = await db.execute(
                            text(
                                """
                                SELECT event_timestamp AS ckpt_ts
                                FROM location_events
                                WHERE event_id = :last_event_id
                                LIMIT 1
                                """
                            ),
                            {"last_event_id": last_event_id},
                        )
                        ckpt_row = resume_result.fetchone()
                        ckpt_ts = ckpt_row.ckpt_ts if ckpt_row else source_start

                        result = await db.execute(
                            text(
                                """
                                SELECT event_id, latitude, longitude, speed, event_timestamp
                                FROM location_events
                                WHERE tenant_id       = :tenant_id
                                  AND processing_state = 'PROCESSED'
                                  AND event_timestamp >= :source_start
                                  AND event_timestamp <  :source_end
                                  AND (event_timestamp > :ckpt_ts
                                       OR (event_timestamp = :ckpt_ts
                                           AND event_id > :last_event_id))
                                ORDER BY event_timestamp ASC, event_id ASC
                                LIMIT :batch_size
                                """
                            ),
                            {
                                "tenant_id": tenant_id,
                                "source_start": source_start,
                                "source_end": source_end,
                                "ckpt_ts": ckpt_ts,
                                "last_event_id": last_event_id,
                                "batch_size": _BATCH_SIZE,
                            },
                        )

                    batch = result.fetchall()

                if not batch:
                    break

                # Process events in this batch
                async with self._session_factory() as db:
                    async with db.begin():
                        for event_row in batch:
                            await self._process_event(
                                db,
                                job_id=job_id,
                                tenant_id=tenant_id,
                                lat=event_row.latitude,
                                lon=event_row.longitude,
                                speed=event_row.speed,
                                event_ts=event_row.event_timestamp,
                            )
                            processed += 1
                            last_event_id = event_row.event_id

                            # Checkpoint inside the same transaction
                            if processed % _CHECKPOINT_EVERY == 0:
                                await db.execute(
                                    text(
                                        """
                                        UPDATE replay_jobs
                                        SET events_processed          = :processed,
                                            last_checkpoint_at        = :now,
                                            last_checkpoint_event_id  = :last_event_id
                                        WHERE id = :job_id
                                        """
                                    ),
                                    {
                                        "processed": processed,
                                        "now": datetime.now(tz=timezone.utc),
                                        "last_event_id": last_event_id,
                                        "job_id": job_id,
                                    },
                                )

                # Exit if cancelled
                if not self._running:
                    break

                if len(batch) < _BATCH_SIZE:
                    break  # Last batch — done

            # Mark COMPLETED
            async with self._session_factory() as db:
                async with db.begin():
                    await db.execute(
                        text(
                            """
                            UPDATE replay_jobs
                            SET status           = 'COMPLETED',
                                events_processed = :processed,
                                completed_at     = :now
                            WHERE id = :job_id
                            """
                        ),
                        {
                            "processed": processed,
                            "now": datetime.now(tz=timezone.utc),
                            "job_id": job_id,
                        },
                    )

            logger.info(
                "replay_job_completed",
                job_id=str(job_id),
                events_processed=processed,
            )

        except Exception as exc:
            logger.error(
                "replay_job_failed",
                job_id=str(job_id),
                error=str(exc),
                exc_info=True,
            )
            try:
                async with self._session_factory() as db:
                    async with db.begin():
                        await db.execute(
                            text(
                                """
                                UPDATE replay_jobs
                                SET status        = 'FAILED',
                                    error_message = :error
                                WHERE id = :job_id
                                """
                            ),
                            {"error": str(exc)[:1000], "job_id": job_id},
                        )
            except Exception:
                pass

    async def _process_event(
        self,
        db: AsyncSession,
        *,
        job_id: uuid.UUID,
        tenant_id: uuid.UUID,
        lat: float,
        lon: float,
        speed: Optional[float],
        event_ts: datetime,
    ) -> None:
        """
        Compute H3 cells and UPSERT into replay_spatial_aggregations.

        NEVER writes to spatial_aggregations (the live table).
        """
        window_start = _floor_to_hour(event_ts)
        window_end = window_start + timedelta(hours=1)
        now = datetime.now(tz=timezone.utc)

        for resolution in _H3_RESOLUTIONS:
            h3_cell = h3.latlng_to_cell(lat, lon, resolution)
            await db.execute(
                text(
                    """
                    INSERT INTO replay_spatial_aggregations
                        (id, job_id, tenant_id, h3_cell_id, h3_resolution,
                         window_start, window_end,
                         device_count, event_count, avg_speed)
                    VALUES (
                        :id, :job_id, :tenant_id, :h3_cell, :resolution,
                        :window_start, :window_end,
                        1, 1, :speed
                    )
                    ON CONFLICT (id) DO NOTHING
                    """
                ),
                {
                    "id": uuid.uuid4(),
                    "job_id": job_id,
                    "tenant_id": tenant_id,
                    "h3_cell": h3_cell,
                    "resolution": resolution,
                    "window_start": window_start,
                    "window_end": window_end,
                    "speed": speed,
                },
            )

    async def _detect_stuck_jobs(self) -> None:
        """Mark RUNNING jobs that haven't checkpointed within STUCK_JOB_TIMEOUT_SECONDS."""
        settings = get_settings()
        cutoff = datetime.now(tz=timezone.utc) - timedelta(
            seconds=settings.STUCK_JOB_TIMEOUT_SECONDS
        )
        async with self._session_factory() as db:
            async with db.begin():
                await db.execute(
                    text(
                        """
                        UPDATE replay_jobs
                        SET status = 'INTERRUPTED'
                        WHERE status = 'RUNNING'
                          AND (last_checkpoint_at IS NULL OR last_checkpoint_at < :cutoff)
                          AND started_at < :cutoff
                        """
                    ),
                    {"cutoff": cutoff},
                )
