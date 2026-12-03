"""
Unit tests for GeoWorker (app/workers/geo_worker.py).

All DB interactions are mocked — no real PostgreSQL required.
Tests verify:
  - parse errors are propagated (bad JSON)
  - _update_location_event issues the correct SQL fragment
  - _upsert_latest_location uses a timestamp-guarded ON CONFLICT clause
  - _publish_downstream sends to both geofence-events and analytics-events
  - full process_message wires these together correctly
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest


def _make_msg(payload: dict) -> MagicMock:
    msg = MagicMock()
    msg.value = json.dumps(payload).encode("utf-8")
    return msg


def _base_payload(**overrides) -> dict:
    base = {
        "schema_version": 1,
        "event_id": str(uuid.uuid4()),
        "device_id": str(uuid.uuid4()),
        "tenant_id": str(uuid.uuid4()),
        "latitude": 37.7749,
        "longitude": -122.4194,
        "speed": 55.0,
        "heading": 180.0,
        "event_timestamp": "2024-01-15T12:00:00+00:00",
        "ingested_at": "2024-01-15T12:00:01+00:00",
        "processing_state": "DURABLY_ACCEPTED",
    }
    base.update(overrides)
    return base


def _make_db_ctx():
    """AsyncMock DB session that supports `async with db.begin()`."""
    db = AsyncMock()
    begin_ctx = MagicMock()
    begin_ctx.__aenter__ = AsyncMock(return_value=None)
    begin_ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=begin_ctx)
    db.execute = AsyncMock(return_value=MagicMock())
    return db


def _make_session_factory(db):
    """Return an async_sessionmaker-like context manager that yields `db`."""
    factory = MagicMock()
    session_ctx = MagicMock()
    session_ctx.__aenter__ = AsyncMock(return_value=db)
    session_ctx.__aexit__ = AsyncMock(return_value=False)
    factory.return_value = session_ctx
    return factory


def _make_worker(session_factory=None, kafka_producer=None):
    from app.workers.geo_worker import GeoWorker

    sf = session_factory or _make_session_factory(_make_db_ctx())
    kp = kafka_producer or AsyncMock()
    return GeoWorker(
        bootstrap_servers="localhost:9092",
        session_factory=sf,
        kafka_producer=kp,
    )


class TestGeoWorkerProcessMessage:
    async def test_process_message_calls_db_and_publishes(self):
        """Happy path: DB is called, then two Kafka messages are sent."""
        db = _make_db_ctx()
        sf = _make_session_factory(db)
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        payload = _base_payload()
        msg = _make_msg(payload)

        await worker.process_message(msg)

        # DB execute called at least twice (update + upsert)
        assert db.execute.call_count >= 2

        # Kafka producer called twice (geofence-events + analytics-events)
        assert kp.send_and_wait.call_count == 2
        topics = {c.kwargs.get("value") or c.args[0] for c in kp.send_and_wait.call_args_list}
        # Verify topic names in args
        called_topics = [c.args[0] for c in kp.send_and_wait.call_args_list]
        assert "geofence-events" in called_topics
        assert "analytics-events" in called_topics

    async def test_process_message_bad_json_raises(self):
        """Malformed Kafka message raises ValueError before any DB call."""
        worker = _make_worker()
        msg = MagicMock()
        msg.value = b"not-json"

        with pytest.raises(ValueError, match="Invalid JSON"):
            await worker.process_message(msg)

    async def test_process_message_missing_field_raises(self):
        """Message missing required fields raises ValueError."""
        worker = _make_worker()
        payload = _base_payload()
        del payload["tenant_id"]
        msg = _make_msg(payload)

        with pytest.raises(ValueError, match="missing required fields"):
            await worker.process_message(msg)

    async def test_update_location_event_sql_contains_st_makepoint(self):
        """_update_location_event issues SQL with ST_MakePoint and PROCESSED state."""
        db = _make_db_ctx()
        worker = _make_worker()

        from sqlalchemy import text

        await worker._update_location_event(
            db,
            event_id=uuid.uuid4(),
            latitude=10.0,
            longitude=20.0,
            now=datetime.now(tz=timezone.utc),
        )

        db.execute.assert_awaited_once()
        call_args = db.execute.call_args
        sql_obj = call_args.args[0]
        sql_str = str(sql_obj)
        assert "ST_MakePoint" in sql_str
        assert "PROCESSED" in sql_str

    async def test_upsert_latest_location_sql_contains_on_conflict(self):
        """_upsert_latest_location uses ON CONFLICT DO UPDATE with timestamp guard."""
        db = _make_db_ctx()
        worker = _make_worker()

        await worker._upsert_latest_location(
            db,
            device_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            latitude=10.0,
            longitude=20.0,
            speed=50.0,
            heading=90.0,
            event_id=uuid.uuid4(),
            event_timestamp=datetime(2024, 1, 15, 12, 0, 0, tzinfo=timezone.utc),
            now=datetime.now(tz=timezone.utc),
        )

        db.execute.assert_awaited_once()
        sql_str = str(db.execute.call_args.args[0])
        assert "ON CONFLICT" in sql_str
        assert "event_timestamp" in sql_str

    async def test_publish_downstream_sends_to_correct_topics(self):
        """_publish_downstream sends one message to geofence-events and one to analytics-events."""
        kp = AsyncMock()
        worker = _make_worker(kafka_producer=kp)

        await worker._publish_downstream(
            event_id=uuid.uuid4(),
            device_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            latitude=37.0,
            longitude=-122.0,
            speed=None,
            heading=None,
            event_timestamp=datetime(2024, 1, 15, tzinfo=timezone.utc),
            processing_state="PROCESSED",
        )

        assert kp.send_and_wait.call_count == 2
        topics = [c.args[0] for c in kp.send_and_wait.call_args_list]
        assert "geofence-events" in topics
        assert "analytics-events" in topics

    async def test_publish_downstream_uses_device_id_as_key(self):
        """Partition key must be device_id bytes for per-device ordering."""
        kp = AsyncMock()
        worker = _make_worker(kafka_producer=kp)
        device_id = uuid.uuid4()

        await worker._publish_downstream(
            event_id=uuid.uuid4(),
            device_id=device_id,
            tenant_id=uuid.uuid4(),
            latitude=37.0,
            longitude=-122.0,
            speed=None,
            heading=None,
            event_timestamp=datetime(2024, 1, 15, tzinfo=timezone.utc),
            processing_state="PROCESSED",
        )

        for c in kp.send_and_wait.call_args_list:
            assert c.kwargs["key"] == str(device_id).encode("utf-8")
