"""
Unit tests for AnalyticsWorker (app/workers/analytics_worker.py).

Tests verify:
  - Happy path: message parsed, H3 cells computed, UPSERT executed for each resolution
  - Watermark advancement: CANDIDATE update triggered when watermark passes window_end
  - Late-event handling: late_event_count incremented for events before watermark
  - window floor: event_timestamp correctly truncated to hour boundary
  - Bad JSON raises ValueError
  - Missing required field raises ValueError
  - _upsert SQL contains expected keywords (H3 cell, event_count, avg_speed, ON CONFLICT)
  - process_message uses correct H3 resolution levels (7 and 9)
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest


# ---------------------------------------------------------------------------
# Test helpers
# ---------------------------------------------------------------------------

def _make_msg(payload: dict) -> MagicMock:
    msg = MagicMock()
    msg.value = json.dumps(payload).encode("utf-8")
    return msg


def _analytics_payload(**overrides) -> dict:
    base = {
        "schema_version": 1,
        "event_id": str(uuid.uuid4()),
        "device_id": str(uuid.uuid4()),
        "tenant_id": str(uuid.uuid4()),
        "latitude": 37.7749,
        "longitude": -122.4194,
        "speed": 15.0,
        "heading": 180.0,
        "event_timestamp": "2024-01-15T14:30:00+00:00",
        "processing_state": "PROCESSED",
    }
    base.update(overrides)
    return base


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
    from app.workers.analytics_worker import AnalyticsWorker

    sf = session_factory or MagicMock()
    return AnalyticsWorker(
        bootstrap_servers="localhost:9092",
        session_factory=sf,
    )


# ---------------------------------------------------------------------------
# Window floor helper
# ---------------------------------------------------------------------------

class TestFloorToHour:
    def test_already_on_hour(self):
        from app.workers.analytics_worker import _floor_to_hour
        dt = datetime(2024, 1, 15, 14, 0, 0, tzinfo=timezone.utc)
        assert _floor_to_hour(dt) == dt

    def test_mid_hour(self):
        from app.workers.analytics_worker import _floor_to_hour
        dt = datetime(2024, 1, 15, 14, 30, 45, 123456, tzinfo=timezone.utc)
        expected = datetime(2024, 1, 15, 14, 0, 0, 0, tzinfo=timezone.utc)
        assert _floor_to_hour(dt) == expected

    def test_last_second_of_hour(self):
        from app.workers.analytics_worker import _floor_to_hour
        dt = datetime(2024, 1, 15, 14, 59, 59, tzinfo=timezone.utc)
        expected = datetime(2024, 1, 15, 14, 0, 0, tzinfo=timezone.utc)
        assert _floor_to_hour(dt) == expected


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------

class TestAnalyticsWorkerHappyPath:
    async def test_process_message_calls_upsert_for_each_resolution(self):
        """
        process_message must call _upsert_spatial_aggregation once per H3 resolution.
        Default resolutions are 7 and 9 → 2 execute calls for the UPSERT, plus
        1 for watermark advancement.
        """
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        with patch.object(worker, "_upsert_spatial_aggregation", new=AsyncMock()) as mock_upsert:
            with patch.object(worker, "_advance_watermark_windows", new=AsyncMock()):
                await worker.process_message(_make_msg(_analytics_payload()))

        # 2 resolutions → 2 calls
        assert mock_upsert.await_count == 2
        resolutions_used = {c.kwargs["resolution"] for c in mock_upsert.await_args_list}
        assert resolutions_used == {7, 9}

    async def test_process_message_calls_advance_watermark(self):
        """Watermark advancement must be called once per message."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        with patch.object(worker, "_upsert_spatial_aggregation", new=AsyncMock()):
            with patch.object(
                worker, "_advance_watermark_windows", new=AsyncMock()
            ) as mock_advance:
                await worker.process_message(_make_msg(_analytics_payload()))

        mock_advance.assert_awaited_once()

    async def test_process_message_does_not_record_late_event_for_on_time_event(self):
        """
        On-time event (event_ts >= watermark) must NOT call _record_late_event.
        Watermark starts empty; first event is never late.
        """
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        with patch.object(worker, "_upsert_spatial_aggregation", new=AsyncMock()):
            with patch.object(worker, "_advance_watermark_windows", new=AsyncMock()):
                with patch.object(
                    worker, "_record_late_event", new=AsyncMock()
                ) as mock_late:
                    await worker.process_message(_make_msg(_analytics_payload()))

        mock_late.assert_not_awaited()

    async def test_watermark_updated_after_each_message(self):
        """Watermark must track the maximum event_timestamp seen per tenant."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        t1_payload = _analytics_payload(event_timestamp="2024-01-15T10:00:00+00:00")
        t2_payload = {**t1_payload, "event_timestamp": "2024-01-15T12:00:00+00:00"}
        t1_payload["tenant_id"] = t2_payload["tenant_id"]  # same tenant

        with patch.object(worker, "_upsert_spatial_aggregation", new=AsyncMock()):
            with patch.object(worker, "_advance_watermark_windows", new=AsyncMock()):
                await worker.process_message(_make_msg(t1_payload))
                await worker.process_message(_make_msg(t2_payload))

        tenant_id = t1_payload["tenant_id"]
        expected_min = datetime(2024, 1, 15, 11, 0, 0, tzinfo=timezone.utc)
        assert worker._watermarks[tenant_id] >= expected_min

    async def test_late_event_triggers_record_late(self):
        """
        An event with an event_timestamp well before the current watermark is treated
        as a late event: _record_late_event must be called.
        """
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        # Establish a high watermark by processing a recent event first
        base_payload = _analytics_payload(event_timestamp="2024-01-15T14:00:00+00:00")
        tid = base_payload["tenant_id"]

        # Inject watermark directly (simulates prior messages having advanced it)
        worker._watermarks[tid] = datetime(2024, 1, 15, 14, 0, 0, tzinfo=timezone.utc)

        # Now send an event from 2 hours earlier (clearly late)
        late_payload = {**base_payload, "event_timestamp": "2024-01-15T11:00:00+00:00"}

        with patch.object(worker, "_upsert_spatial_aggregation", new=AsyncMock()):
            with patch.object(worker, "_advance_watermark_windows", new=AsyncMock()):
                with patch.object(
                    worker, "_record_late_event", new=AsyncMock()
                ) as mock_late:
                    await worker.process_message(_make_msg(late_payload))

        mock_late.assert_awaited_once()


# ---------------------------------------------------------------------------
# SQL content tests
# ---------------------------------------------------------------------------

class TestAnalyticsWorkerSQL:
    async def test_upsert_sql_contains_on_conflict(self):
        """_upsert_spatial_aggregation must use ON CONFLICT upsert."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        with patch.object(worker, "_advance_watermark_windows", new=AsyncMock()):
            with patch.object(worker, "_record_late_event", new=AsyncMock()):
                await worker.process_message(_make_msg(_analytics_payload()))

        # Collect all SQL executed
        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list
            if c.args
        )
        assert "ON CONFLICT" in all_sql

    async def test_upsert_sql_contains_avg_speed_formula(self):
        """_upsert_spatial_aggregation must include the online avg_speed formula."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        with patch.object(worker, "_advance_watermark_windows", new=AsyncMock()):
            with patch.object(worker, "_record_late_event", new=AsyncMock()):
                await worker.process_message(_make_msg(_analytics_payload()))

        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list
            if c.args
        )
        assert "avg_speed" in all_sql
        assert "event_count" in all_sql

    async def test_watermark_sql_marks_candidate(self):
        """_advance_watermark_windows SQL must update status to CANDIDATE."""
        db = _make_db()
        sf = _make_session_factory(db)
        worker = _make_worker(session_factory=sf)

        with patch.object(worker, "_upsert_spatial_aggregation", new=AsyncMock()):
            with patch.object(worker, "_record_late_event", new=AsyncMock()):
                await worker.process_message(_make_msg(_analytics_payload()))

        # This call goes directly to db.execute since we only patched _upsert
        all_sql = " ".join(
            str(c.args[0]) for c in db.execute.await_args_list
            if c.args
        )
        assert "CANDIDATE" in all_sql


# ---------------------------------------------------------------------------
# Parse / schema errors
# ---------------------------------------------------------------------------

class TestAnalyticsWorkerErrors:
    async def test_bad_json_raises_value_error(self):
        worker = _make_worker()
        msg = MagicMock()
        msg.value = b"not-json"

        with pytest.raises(ValueError):
            await worker.process_message(msg)

    async def test_missing_required_field_raises_value_error(self):
        worker = _make_worker()
        payload = _analytics_payload()
        del payload["event_id"]

        with pytest.raises(ValueError):
            await worker.process_message(_make_msg(payload))
