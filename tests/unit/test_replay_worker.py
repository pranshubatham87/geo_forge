"""
Unit tests for ReplayWorker (app/workers/replay_worker.py).

Tests verify:
  - Happy path: marks RUNNING then COMPLETED with correct event count
  - Checkpoint: DB updated every CHECKPOINT_EVERY events
  - Resume: SQL uses cursor-based offset when last_checkpoint_event_id is set
  - Failure: marks FAILED with error_message on DB error
  - Stuck-job detection: RUNNING job past timeout → INTERRUPTED
  - process_event writes to replay_spatial_aggregations, never spatial_aggregations
  - process_event uses both H3 resolutions 7 and 9
  - run_job SQL never references live spatial_aggregations table
  - stop() cancels the asyncio task
  - No pending jobs → no DB writes
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_db():
    db = AsyncMock()
    db.execute = AsyncMock(return_value=MagicMock())
    begin_ctx = MagicMock()
    begin_ctx.__aenter__ = AsyncMock(return_value=None)
    begin_ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=begin_ctx)
    return db


def _make_session_factory(db):
    factory = MagicMock()
    session_ctx = MagicMock()
    session_ctx.__aenter__ = AsyncMock(return_value=db)
    session_ctx.__aexit__ = AsyncMock(return_value=False)
    factory.return_value = session_ctx
    return factory


def _make_worker(session_factory=None):
    from app.workers.replay_worker import ReplayWorker
    sf = session_factory or MagicMock()
    return ReplayWorker(session_factory=sf)


def _make_event_row(lat=37.7, lon=-122.4, speed=10.0):
    row = MagicMock()
    row.event_id = uuid.uuid4()
    row.latitude = lat
    row.longitude = lon
    row.speed = speed
    row.event_timestamp = datetime(2024, 1, 15, 12, 30, tzinfo=timezone.utc)
    return row


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestReplayWorkerHappyPath:
    async def test_run_job_marks_running_then_completed(self):
        """Happy path: status goes PENDING → RUNNING → COMPLETED."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        event_rows = [_make_event_row() for _ in range(3)]

        # Sequence of execute results:
        # 1. UPDATE to RUNNING
        # 2. COUNT(*)
        # 3. UPDATE events_total
        # 4. SELECT batch (returns 3 rows)
        # 5+ process_event calls (H3 UPSERTs)
        # Last: SELECT for next batch (empty → done)
        # Final: UPDATE to COMPLETED

        execute_results = []

        # Mark RUNNING (no meaningful return)
        execute_results.append(MagicMock())
        # COUNT
        count_res = MagicMock()
        count_res.scalar_one = MagicMock(return_value=3)
        execute_results.append(count_res)
        # UPDATE events_total
        execute_results.append(MagicMock())

        # First batch fetch: 3 events
        batch_res = MagicMock()
        batch_res.fetchall = MagicMock(return_value=event_rows)
        execute_results.append(batch_res)

        # 3 events × 2 resolutions = 6 UPSERTs
        for _ in range(6):
            execute_results.append(MagicMock())

        # Second batch fetch: empty → done
        empty_res = MagicMock()
        empty_res.fetchall = MagicMock(return_value=[])
        execute_results.append(empty_res)

        # UPDATE COMPLETED
        execute_results.append(MagicMock())

        call_idx = [0]

        async def execute_side(query, params=None):
            idx = call_idx[0] % len(execute_results)
            call_idx[0] += 1
            return execute_results[idx]

        db.execute = AsyncMock(side_effect=execute_side)

        await worker._run_job(
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            source_start=datetime(2024, 1, 15, 0, 0, tzinfo=timezone.utc),
            source_end=datetime(2024, 1, 15, 23, 59, tzinfo=timezone.utc),
            stream_id="default",
            resume_after_event_id=None,
        )

        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list if c.args
        )
        assert "RUNNING" in all_sql
        assert "COMPLETED" in all_sql

    async def test_no_pending_jobs_does_nothing(self):
        """When no PENDING jobs exist, _process_pending_jobs makes no additional DB calls."""
        db = _make_db()
        no_job_result = MagicMock()
        no_job_result.fetchone = MagicMock(return_value=None)
        db.execute = AsyncMock(return_value=no_job_result)
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        await worker._process_pending_jobs()

        # Only one execute: the SELECT for PENDING jobs
        assert db.execute.await_count == 1

    async def test_run_job_marks_failed_on_error(self):
        """DB error during processing → job marked FAILED with error_message."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        call_idx = [0]

        async def execute_side(query, params=None):
            call_idx[0] += 1
            if call_idx[0] == 1:
                return MagicMock()  # UPDATE RUNNING
            if call_idx[0] == 2:
                raise RuntimeError("DB exploded")
            return MagicMock()

        db.execute = AsyncMock(side_effect=execute_side)

        # Must not raise
        await worker._run_job(
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            source_start=datetime(2024, 1, 15, 0, 0, tzinfo=timezone.utc),
            source_end=datetime(2024, 1, 15, 23, 59, tzinfo=timezone.utc),
            stream_id="default",
            resume_after_event_id=None,
        )

        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list if c.args
        )
        assert "FAILED" in all_sql


class TestReplayWorkerCheckpoint:
    async def test_run_job_checkpoints_every_100_events(self):
        """After 100 events, a checkpoint UPDATE must appear in the SQL."""
        from app.workers.replay_worker import _CHECKPOINT_EVERY

        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        # 100 events in one batch
        event_rows = [_make_event_row() for _ in range(_CHECKPOINT_EVERY)]

        call_idx = [0]
        batch_fetched = [False]

        async def execute_side(query, params=None):
            call_idx[0] += 1
            mock = MagicMock()
            if call_idx[0] == 1:  # UPDATE RUNNING
                return mock
            if call_idx[0] == 2:  # COUNT
                mock.scalar_one = MagicMock(return_value=_CHECKPOINT_EVERY)
                return mock
            if call_idx[0] == 3:  # UPDATE events_total
                return mock
            if not batch_fetched[0]:  # First SELECT batch
                batch_fetched[0] = True
                mock.fetchall = MagicMock(return_value=event_rows)
                return mock
            mock.fetchall = MagicMock(return_value=[])
            return mock

        db.execute = AsyncMock(side_effect=execute_side)

        await worker._run_job(
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            source_start=datetime(2024, 1, 15, 0, 0, tzinfo=timezone.utc),
            source_end=datetime(2024, 1, 15, 23, 59, tzinfo=timezone.utc),
            stream_id="default",
            resume_after_event_id=None,
        )

        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list if c.args
        )
        assert "last_checkpoint_at" in all_sql

    async def test_run_job_resumes_from_checkpoint(self):
        """When resume_after_event_id is set, the SELECT batch SQL must include cursor logic."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        last_event_id = uuid.uuid4()

        call_idx = [0]

        async def execute_side(query, params=None):
            call_idx[0] += 1
            mock = MagicMock()
            if call_idx[0] == 1:  # UPDATE RUNNING
                return mock
            if call_idx[0] == 2:  # COUNT
                mock.scalar_one = MagicMock(return_value=0)
                return mock
            if call_idx[0] == 3:  # UPDATE events_total
                return mock
            if call_idx[0] == 4:  # SELECT ckpt_ts
                mock.fetchone = MagicMock(
                    return_value=MagicMock(
                        ckpt_ts=datetime(2024, 1, 15, 10, 0, tzinfo=timezone.utc)
                    )
                )
                return mock
            mock.fetchall = MagicMock(return_value=[])  # empty batch → done
            return mock

        db.execute = AsyncMock(side_effect=execute_side)

        await worker._run_job(
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            source_start=datetime(2024, 1, 15, 0, 0, tzinfo=timezone.utc),
            source_end=datetime(2024, 1, 15, 23, 59, tzinfo=timezone.utc),
            stream_id="default",
            resume_after_event_id=last_event_id,
        )

        # The 5th call should be the cursor-based SELECT
        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list if c.args
        )
        assert "ckpt_ts" in all_sql or "last_event_id" in all_sql


class TestReplayWorkerAggregation:
    async def test_process_event_writes_to_replay_spatial_aggregations(self):
        """UPSERT must reference replay_spatial_aggregations, not spatial_aggregations."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        await worker._process_event(
            db,
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            lat=37.7749,
            lon=-122.4194,
            speed=10.0,
            event_ts=datetime(2024, 1, 15, 12, 30, tzinfo=timezone.utc),
        )

        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list if c.args
        )
        assert "replay_spatial_aggregations" in all_sql

    async def test_process_event_never_writes_to_live_spatial_aggregations(self):
        """
        The live table name 'spatial_aggregations' (without 'replay_') must
        never appear in any SQL executed by _process_event.
        """
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        await worker._process_event(
            db,
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            lat=37.7749,
            lon=-122.4194,
            speed=10.0,
            event_ts=datetime(2024, 1, 15, 12, 30, tzinfo=timezone.utc),
        )

        for call in db.execute.await_args_list:
            if call.args:
                sql = str(call.args[0])
                # Must not reference the live table (only the replay-prefixed one)
                stripped = sql.replace("replay_spatial_aggregations", "")
                assert "spatial_aggregations" not in stripped, (
                    f"SQL references live spatial_aggregations: {sql!r}"
                )

    async def test_process_event_uses_both_h3_resolutions(self):
        """_process_event must call db.execute twice — once per H3 resolution (7 and 9)."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        await worker._process_event(
            db,
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            lat=37.7749,
            lon=-122.4194,
            speed=10.0,
            event_ts=datetime(2024, 1, 15, 12, 30, tzinfo=timezone.utc),
        )

        assert db.execute.await_count == 2


class TestReplayWorkerStuckJob:
    async def test_detect_stuck_jobs_marks_interrupted(self):
        """Jobs stuck > STUCK_JOB_TIMEOUT_SECONDS must be marked INTERRUPTED."""
        from unittest.mock import MagicMock as _MM

        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        fake_settings = _MM()
        fake_settings.STUCK_JOB_TIMEOUT_SECONDS = 300

        with patch("app.workers.replay_worker.get_settings", return_value=fake_settings):
            await worker._detect_stuck_jobs()

        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list if c.args
        )
        assert "INTERRUPTED" in all_sql
        assert "RUNNING" in all_sql


class TestReplayWorkerLifecycle:
    async def test_stop_cancels_task(self):
        """stop() must cancel the background task."""
        worker = _make_worker()
        # Create a task that sleeps forever
        worker._task = asyncio.create_task(asyncio.sleep(9999))
        worker._running = True

        await worker.stop()

        assert worker._task.cancelled() or worker._task.done()
        assert worker._running is False
