"""
Distributed failure scenario tests.

Verifies that each subsystem handles infrastructure failures gracefully —
Kafka errors, DB errors, Redis errors — without crashing or blocking.

Each test drives the smallest testable unit (process_message, _handle_message,
or a service function) rather than the full _run_loop, to stay fast and avoid
complex async-iterator mocking.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ── Helpers ───────────────────────────────────────────────────────────────────

def _make_msg(payload: dict) -> MagicMock:
    msg = MagicMock()
    msg.value = json.dumps(payload).encode("utf-8")
    msg.topic = "test-topic"
    msg.partition = 0
    msg.offset = 0
    return msg


def _location_payload(**overrides) -> dict:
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


def _make_db_ctx(execute_side_effect=None):
    db = AsyncMock()
    begin_ctx = MagicMock()
    begin_ctx.__aenter__ = AsyncMock(return_value=None)
    begin_ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=begin_ctx)
    db.execute = AsyncMock(
        return_value=MagicMock(),
        side_effect=execute_side_effect,
    )
    return db


def _make_session_factory(db):
    factory = MagicMock()
    session_ctx = MagicMock()
    session_ctx.__aenter__ = AsyncMock(return_value=db)
    session_ctx.__aexit__ = AsyncMock(return_value=False)
    factory.return_value = session_ctx
    return factory


def _make_geo_worker(db=None, kafka_producer=None):
    from app.workers.geo_worker import GeoWorker
    _db = db or _make_db_ctx()
    sf = _make_session_factory(_db)
    kp = kafka_producer or AsyncMock()
    return GeoWorker(
        bootstrap_servers="localhost:9092",
        session_factory=sf,
        kafka_producer=kp,
    )


# ── GeoWorker failure scenarios ───────────────────────────────────────────────

class TestGeoWorkerFailures:
    async def test_malformed_json_raises_before_db(self):
        """Malformed JSON is rejected before any DB interaction."""
        db = _make_db_ctx()
        worker = _make_geo_worker(db=db)

        msg = MagicMock()
        msg.value = b"not-valid-json"

        with pytest.raises(ValueError):
            await worker.process_message(msg)

        db.execute.assert_not_called()

    async def test_missing_required_field_raises_before_db(self):
        """Message missing 'tenant_id' raises ValueError before any DB call."""
        db = _make_db_ctx()
        worker = _make_geo_worker(db=db)

        payload = _location_payload()
        del payload["tenant_id"]
        msg = _make_msg(payload)

        with pytest.raises(ValueError):
            await worker.process_message(msg)

        db.execute.assert_not_called()

    async def test_kafka_producer_timeout_propagates(self):
        """KafkaTimeoutError from producer.send_and_wait propagates out of process_message."""
        from aiokafka.errors import KafkaTimeoutError

        kp = AsyncMock()
        kp.send_and_wait = AsyncMock(side_effect=KafkaTimeoutError())
        worker = _make_geo_worker(kafka_producer=kp)

        msg = _make_msg(_location_payload())
        with pytest.raises(KafkaTimeoutError):
            await worker.process_message(msg)

    async def test_db_operational_error_propagates(self):
        """OperationalError from db.execute propagates out of process_message."""
        from sqlalchemy.exc import OperationalError

        db = _make_db_ctx(
            execute_side_effect=OperationalError("conn lost", None, None)
        )
        worker = _make_geo_worker(db=db)

        msg = _make_msg(_location_payload())
        with pytest.raises(OperationalError):
            await worker.process_message(msg)


# ── GeofenceWorker failure scenarios ─────────────────────────────────────────

class TestGeofenceWorkerFailures:
    async def test_no_geofences_no_kafka_publish(self):
        """GeofenceWorker emits no Kafka events when no geofences match."""
        from app.workers.geofence_worker import GeofenceWorker

        db = _make_db_ctx()
        empty_result = MagicMock()
        empty_result.fetchall = MagicMock(return_value=[])
        db.execute = AsyncMock(return_value=empty_result)

        sf = _make_session_factory(db)
        kp = AsyncMock()
        redis = AsyncMock()
        redis.get = AsyncMock(return_value=None)

        worker = GeofenceWorker(
            bootstrap_servers="localhost:9092",
            session_factory=sf,
            redis=redis,
            kafka_producer=kp,
        )

        payload = {
            "schema_version": 1,
            "event_id": str(uuid.uuid4()),
            "device_id": str(uuid.uuid4()),
            "tenant_id": str(uuid.uuid4()),
            "latitude": 37.7749,
            "longitude": -122.4194,
            "speed": 10.0,
            "heading": 90.0,
            "event_timestamp": "2024-01-15T12:00:00+00:00",
            "ingested_at": "2024-01-15T12:00:01+00:00",
            "processing_state": "PROCESSED",
        }
        msg = _make_msg(payload)

        await worker.process_message(msg)
        kp.send_and_wait.assert_not_called()

    async def test_malformed_message_raises_before_db(self):
        """Malformed geofence event message raises before any DB call."""
        from app.workers.geofence_worker import GeofenceWorker

        db = _make_db_ctx()
        sf = _make_session_factory(db)
        kp = AsyncMock()
        redis = AsyncMock()

        worker = GeofenceWorker(
            bootstrap_servers="localhost:9092",
            session_factory=sf,
            redis=redis,
            kafka_producer=kp,
        )

        msg = MagicMock()
        msg.value = b"bad-json"

        with pytest.raises(ValueError):
            await worker.process_message(msg)

        db.execute.assert_not_called()


# ── AnalyticsWorker failure scenarios ────────────────────────────────────────

class TestAnalyticsWorkerFailures:
    async def test_malformed_message_raises_before_db(self):
        """Malformed analytics message raises ValueError before DB interaction."""
        from app.workers.analytics_worker import AnalyticsWorker

        db = _make_db_ctx()
        sf = _make_session_factory(db)
        worker = AnalyticsWorker(
            bootstrap_servers="localhost:9092",
            session_factory=sf,
        )

        msg = MagicMock()
        msg.value = b"bad-json"

        with pytest.raises(ValueError):
            await worker.process_message(msg)

        db.execute.assert_not_called()


# ── WSNotificationConsumer failure scenarios ──────────────────────────────────

class TestWSConsumerFailures:
    async def test_malformed_kafka_message_is_skipped(self):
        """WSNotificationConsumer skips a message with invalid JSON — no broadcast."""
        from app.websocket.consumer import WSNotificationConsumer

        manager = AsyncMock()
        manager.broadcast_to_tenant = AsyncMock()
        consumer = WSNotificationConsumer(
            bootstrap_servers="localhost:9092",
            manager=manager,
        )

        msg = MagicMock()
        msg.value = b"not-valid-json"
        await consumer._handle_message(msg)

        manager.broadcast_to_tenant.assert_not_called()

    async def test_missing_tenant_id_is_skipped(self):
        """WSNotificationConsumer skips message with no tenant_id key."""
        from app.websocket.consumer import WSNotificationConsumer

        manager = AsyncMock()
        manager.broadcast_to_tenant = AsyncMock()
        consumer = WSNotificationConsumer(
            bootstrap_servers="localhost:9092",
            manager=manager,
        )

        msg = MagicMock()
        msg.value = json.dumps({"type": "event"}).encode()
        await consumer._handle_message(msg)

        manager.broadcast_to_tenant.assert_not_called()

    async def test_broadcast_failure_propagates(self):
        """RuntimeError from broadcast_to_tenant propagates; outer _run_loop catches it."""
        from app.websocket.consumer import WSNotificationConsumer

        manager = AsyncMock()
        manager.broadcast_to_tenant = AsyncMock(side_effect=RuntimeError("dead clients"))
        consumer = WSNotificationConsumer(
            bootstrap_servers="localhost:9092",
            manager=manager,
        )

        msg = MagicMock()
        msg.value = json.dumps({"tenant_id": str(uuid.uuid4()), "type": "evt"}).encode()

        with pytest.raises(RuntimeError):
            await consumer._handle_message(msg)


# ── Redis failure scenarios ───────────────────────────────────────────────────

@pytest.fixture(autouse=False)
def _env(monkeypatch):
    monkeypatch.setenv("SECRET_KEY", "a" * 64)
    monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
    from app.core.config import get_settings
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


class TestRedisFailures:
    async def test_redis_connection_error_does_not_raise(self, _env):
        """check_and_increment_rate_limit silently passes (fail open) on RedisError."""
        from redis.exceptions import ConnectionError as RedisConnectionError
        from app.services.rate_limiter import check_and_increment_rate_limit

        redis = AsyncMock()
        pipeline = AsyncMock()
        pipeline.incrby = AsyncMock()
        pipeline.expire = AsyncMock()
        pipeline.execute = AsyncMock(side_effect=RedisConnectionError("no conn"))
        redis.pipeline = MagicMock(return_value=pipeline)

        # Must not raise — fail open
        await check_and_increment_rate_limit(redis, "tenant-abc", increment_by=1)

    async def test_redis_timeout_does_not_raise(self, _env):
        """Any RedisError subclass causes fail-open behavior."""
        from redis.exceptions import TimeoutError as RedisTimeoutError
        from app.services.rate_limiter import check_and_increment_rate_limit

        redis = AsyncMock()
        pipeline = AsyncMock()
        pipeline.incrby = AsyncMock()
        pipeline.expire = AsyncMock()
        pipeline.execute = AsyncMock(side_effect=RedisTimeoutError("timeout"))
        redis.pipeline = MagicMock(return_value=pipeline)

        await check_and_increment_rate_limit(redis, "tenant-xyz", increment_by=1)


# ── ReplayWorker failure scenarios ────────────────────────────────────────────

class TestReplayWorkerFailures:
    async def test_no_pending_jobs_returns_immediately(self):
        """_process_pending_jobs returns without error when no PENDING jobs exist."""
        from app.workers.replay_worker import ReplayWorker

        db = _make_db_ctx()
        mock_result = MagicMock()
        mock_result.fetchone = MagicMock(return_value=None)
        db.execute = AsyncMock(return_value=mock_result)
        sf = _make_session_factory(db)
        worker = ReplayWorker(session_factory=sf)

        await worker._process_pending_jobs()
        db.execute.assert_awaited_once()

    async def test_db_error_in_run_job_is_handled_gracefully(self):
        """_run_job catches exceptions and attempts to mark the job FAILED."""
        from app.workers.replay_worker import ReplayWorker

        # First call: mark RUNNING (succeed)
        # Second call: COUNT(*) — succeed, returning 0
        # Third call: update total — raises Exception
        call_count = 0

        async def _side_effect(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return MagicMock()
            if call_count == 2:
                m = MagicMock()
                m.scalar_one = MagicMock(return_value=0)
                return m
            raise Exception("DB connection lost")

        db = _make_db_ctx()
        db.execute = AsyncMock(side_effect=_side_effect)
        sf = _make_session_factory(db)
        worker = ReplayWorker(session_factory=sf)

        now = datetime.now(tz=timezone.utc)
        # Must not raise — exception is caught inside _run_job
        await worker._run_job(
            job_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            source_start=now,
            source_end=now,
            stream_id="stream-1",
            resume_after_event_id=None,
        )
