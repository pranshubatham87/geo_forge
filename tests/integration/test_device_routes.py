"""Integration tests for device and event ingestion routes.

Uses app.dependency_overrides to inject mock DB/Redis/Kafka — no real infrastructure.
"""
from __future__ import annotations

import uuid
import datetime as _dt
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient


# ---------------------------------------------------------------------------
# Module-level app fixture
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def app():
    import os
    os.environ.setdefault("SECRET_KEY", "a" * 64)
    os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
    os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    os.environ.setdefault("REDIS_URL", "redis://:p@localhost:6379/0")
    os.environ.setdefault("ENVIRONMENT", "testing")
    os.environ.setdefault("LOG_LEVEL", "DEBUG")

    from app.core.config import get_settings
    get_settings.cache_clear()
    get_settings()

    from app.main import create_app
    return create_app()


# ---------------------------------------------------------------------------
# Mock helpers
# ---------------------------------------------------------------------------

def _now():
    return _dt.datetime.now(_dt.timezone.utc)


def _make_nested_ctx(flush_raises=None):
    """Return an async context manager mock for db.begin_nested()."""
    nested = MagicMock()
    nested.__aenter__ = AsyncMock(return_value=None)
    # __aexit__ must NOT suppress exceptions (return False/None)
    nested.__aexit__ = AsyncMock(return_value=False)
    return nested


def _make_session(*execute_returns, flush_raises=None):
    session = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.add = MagicMock()
    session.execute = AsyncMock(side_effect=list(execute_returns))

    if flush_raises is not None:
        session.flush = AsyncMock(side_effect=flush_raises)
    else:
        session.flush = AsyncMock()

    # begin_nested() must return an async context manager (not a coroutine)
    session.begin_nested = MagicMock(return_value=_make_nested_ctx())

    async def _refresh(obj):
        now = _now()
        for attr in ("created_at", "updated_at"):
            if getattr(obj, attr, None) is None:
                try:
                    setattr(obj, attr, now)
                except AttributeError:
                    pass

    session.refresh = _refresh
    return session


def _scalar(value):
    r = MagicMock()
    r.scalar_one_or_none.return_value = value
    return r


def _scalars(values):
    r = MagicMock()
    scalars = MagicMock()
    scalars.all.return_value = values
    r.scalars.return_value = scalars
    return r


def _db_override(session):
    async def _gen():
        yield session
    return _gen


def _redis_override(redis):
    async def _gen():
        yield redis
    return _gen


def _kafka_override(producer):
    async def _gen():
        yield producer
    return _gen


def _make_user(role: str = "admin"):
    u = MagicMock()
    u.id = uuid.uuid4()
    u.tenant_id = uuid.uuid4()
    u.email = "admin@acme.example"
    u.role = role
    u.is_active = True
    return u


def _make_device(user=None, tenant_id=None):
    d = MagicMock()
    d.id = uuid.uuid4()
    d.tenant_id = tenant_id or (user.tenant_id if user else uuid.uuid4())
    d.device_name = "TestDevice"
    d.device_type = "gps_tracker"
    d.device_metadata = None
    d.status = "active"
    d.created_at = _now()
    d.updated_at = _now()
    return d


def _make_tenant(user=None):
    t = MagicMock()
    t.id = user.tenant_id if user else uuid.uuid4()
    t.is_active = True
    return t


def _make_redis(over_limit: bool = False, dedup_new: bool = True, should_raise: bool = False):
    """Build a mock Redis that simulates rate limit pipeline + SETNX."""
    from redis.exceptions import RedisError
    mock_pipeline = AsyncMock()
    mock_pipeline.incrby = AsyncMock(return_value=None)
    mock_pipeline.expire = AsyncMock(return_value=None)

    if should_raise:
        mock_pipeline.execute = AsyncMock(side_effect=RedisError("connection refused"))
    elif over_limit:
        mock_pipeline.execute = AsyncMock(return_value=[100001, True])  # > default limit 10000
    else:
        mock_pipeline.execute = AsyncMock(return_value=[1, True])

    mock_redis = MagicMock()
    mock_redis.pipeline = MagicMock(return_value=mock_pipeline)
    # For SETNX dedup: set(..., nx=True) returns True if new, None if duplicate
    mock_redis.set = AsyncMock(return_value=True if dedup_new else None)
    mock_redis.get = AsyncMock(return_value=None)
    mock_redis.delete = AsyncMock(return_value=1)
    return mock_redis


def _make_kafka_producer(should_raise: bool = False):
    from aiokafka.errors import KafkaConnectionError
    producer = MagicMock()
    if should_raise:
        producer.send_and_wait = AsyncMock(side_effect=KafkaConnectionError())
    else:
        record = MagicMock()
        record.topic = "location-events"
        record.partition = 0
        record.offset = 42
        producer.send_and_wait = AsyncMock(return_value=record)
    return producer


def _make_access_token(user):
    from app.services.auth import create_access_token
    return create_access_token(
        user_id=user.id,
        tenant_id=user.tenant_id,
        role=user.role,
    )


# ---------------------------------------------------------------------------
# POST /v1/devices — register device
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestRegisterDevice:
    @pytest_asyncio.fixture
    async def client_user(self, app):
        """Client with an authenticated write-role user."""
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")
        tenant = _make_tenant(user=user)
        session = _make_session()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            yield ac, user, session
        app.dependency_overrides.clear()

    async def test_register_device_returns_201(self, client_user):
        client, user, session = client_user
        resp = await client.post("/v1/devices", json={
            "device_name": "GPS Tracker Alpha",
            "device_type": "gps_tracker",
        })
        assert resp.status_code == 201, resp.text
        body = resp.json()
        assert body["device_name"] == "GPS Tracker Alpha"
        assert body["device_type"] == "gps_tracker"
        assert body["status"] == "active"
        assert "device_id" in body

    async def test_register_device_missing_name_returns_422(self, client_user):
        client, _, _ = client_user
        resp = await client.post("/v1/devices", json={"device_type": "gps_tracker"})
        assert resp.status_code == 422

    async def test_register_device_missing_type_returns_422(self, client_user):
        client, _, _ = client_user
        resp = await client.post("/v1/devices", json={"device_name": "Alpha"})
        assert resp.status_code == 422

    async def test_register_device_read_only_role_returns_403(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="read_only")
        session = _make_session()
        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/devices", json={
                "device_name": "GPS Tracker",
                "device_type": "gps_tracker",
            })
        app.dependency_overrides.clear()
        assert resp.status_code == 403

    async def test_register_device_unauthenticated_returns_401_or_403(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/devices", json={
                "device_name": "GPS",
                "device_type": "gps_tracker",
            })
        assert resp.status_code in (401, 403)


# ---------------------------------------------------------------------------
# GET /v1/devices/{device_id}/location
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestGetDeviceLocation:
    def _make_location(self, device_id, tenant_id):
        loc = MagicMock()
        loc.device_id = device_id
        loc.tenant_id = tenant_id
        loc.latitude = 37.7749
        loc.longitude = -122.4194
        loc.speed = 55.0
        loc.heading = 90.0
        loc.event_timestamp = _now() - _dt.timedelta(minutes=1)
        loc.updated_at = _now()
        return loc

    async def test_get_location_returns_200(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        device_id = uuid.uuid4()
        loc = self._make_location(device_id=device_id, tenant_id=user.tenant_id)
        session = _make_session(_scalar(loc))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{device_id}/location")
        app.dependency_overrides.clear()

        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["latitude"] == 37.7749
        assert body["longitude"] == -122.4194
        assert str(body["device_id"]) == str(device_id)

    async def test_get_location_no_data_returns_404(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        device_id = uuid.uuid4()
        device = _make_device(tenant_id=user.tenant_id)
        device.id = device_id
        # First query (LatestDeviceLocation) returns None, second (Device) returns the device
        session = _make_session(_scalar(None), _scalar(device))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{device_id}/location")
        app.dependency_overrides.clear()

        assert resp.status_code == 404

    async def test_get_location_device_not_found_returns_404(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        device_id = uuid.uuid4()
        # Both queries return None → device not found
        session = _make_session(_scalar(None), _scalar(None))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{device_id}/location")
        app.dependency_overrides.clear()

        assert resp.status_code == 404

    async def test_get_location_unauthenticated_returns_401_or_403(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{uuid.uuid4()}/location")
        assert resp.status_code in (401, 403)


# ---------------------------------------------------------------------------
# GET /v1/devices/{device_id}/trajectory
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestGetDeviceTrajectory:
    def _make_event(self, device_id, tenant_id):
        e = MagicMock()
        e.id = uuid.uuid4()
        e.event_id = uuid.uuid4()
        e.device_id = device_id
        e.tenant_id = tenant_id
        e.latitude = 37.7749
        e.longitude = -122.4194
        e.speed = 30.0
        e.heading = 270.0
        e.event_timestamp = _now() - _dt.timedelta(minutes=5)
        e.created_at = _now() - _dt.timedelta(minutes=5)
        e.processing_state = "DURABLY_ACCEPTED"
        return e

    async def test_get_trajectory_returns_200(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        device_id = uuid.uuid4()
        device = _make_device(tenant_id=user.tenant_id)
        device.id = device_id
        event = self._make_event(device_id=device_id, tenant_id=user.tenant_id)

        # Trajectory: first query verifies device ownership, second gets events
        session = _make_session(_scalar(device), _scalars([event]))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{device_id}/trajectory")
        app.dependency_overrides.clear()

        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert "items" in body
        assert len(body["items"]) == 1
        assert body["next_cursor"] is None

    async def test_get_trajectory_device_not_found_returns_404(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        session = _make_session(_scalar(None))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{uuid.uuid4()}/trajectory")
        app.dependency_overrides.clear()

        assert resp.status_code == 404

    async def test_get_trajectory_empty_returns_200_empty_items(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        device = _make_device(tenant_id=user.tenant_id)
        session = _make_session(_scalar(device), _scalars([]))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{device.id}/trajectory")
        app.dependency_overrides.clear()

        assert resp.status_code == 200
        assert resp.json()["items"] == []

    async def test_get_trajectory_limit_query_param(self, app):
        from app.database.session import get_db
        from app.api.dependencies.auth import get_current_user

        user = _make_user()
        device = _make_device(tenant_id=user.tenant_id)
        session = _make_session(_scalar(device), _scalars([]))

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.get(f"/v1/devices/{device.id}/trajectory?limit=50")
        app.dependency_overrides.clear()

        assert resp.status_code == 200


# ---------------------------------------------------------------------------
# POST /v1/events/batch
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
class TestBatchIngest:
    def _event_payload(self, device_id=None, offset_seconds: int = 10):
        from datetime import timedelta, timezone
        ts = (_dt.datetime.now(tz=timezone.utc) - timedelta(seconds=offset_seconds)).isoformat()
        return {
            "event_id": str(uuid.uuid4()),
            "device_id": str(device_id or uuid.uuid4()),
            "latitude": 37.7749,
            "longitude": -122.4194,
            "speed": 55.0,
            "heading": 90.0,
            "event_timestamp": ts,
        }

    async def test_batch_ingest_accepted_returns_202(self, app):
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")
        device_id = uuid.uuid4()

        # Device ownership query returns device_id
        def _make_scalars_all_rows():
            r = MagicMock()
            r.__iter__ = MagicMock(return_value=iter([(device_id,)]))
            return r

        rows_result = MagicMock()
        rows_result.__iter__ = MagicMock(return_value=iter([(device_id,)]))

        session = _make_session(rows_result)
        redis = _make_redis()
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        payload = {"events": [self._event_payload(device_id=device_id)]}

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        assert resp.status_code == 202, resp.text
        body = resp.json()
        assert "batch_id" in body
        # Must have exactly 1 result and that result must be accepted
        assert body["accepted"] == 1, f"Expected accepted=1, got: {body}"
        assert body["rejected"] == 0
        assert body["duplicate"] == 0
        assert body["too_late"] == 0
        assert body["results"][0]["status"] == "accepted"

    async def test_batch_ingest_too_late_event(self, app):
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user
        from app.core.config import get_settings

        user = _make_user(role="write")
        device_id = uuid.uuid4()

        rows_result = MagicMock()
        rows_result.__iter__ = MagicMock(return_value=iter([(device_id,)]))
        session = _make_session(rows_result)
        redis = _make_redis()
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        # Event older than MAX_LATENESS_SECONDS (default 300s)
        too_old = (_dt.datetime.now(tz=_dt.timezone.utc) - _dt.timedelta(seconds=400)).isoformat()
        payload = {"events": [{
            "event_id": str(uuid.uuid4()),
            "device_id": str(device_id),
            "latitude": 37.0,
            "longitude": -122.0,
            "event_timestamp": too_old,
        }]}

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        assert resp.status_code == 202
        body = resp.json()
        assert body["too_late"] == 1
        assert body["accepted"] == 0

    async def test_batch_ingest_rate_limit_exceeded_returns_429(self, app):
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")

        session = _make_session()
        redis = _make_redis(over_limit=True)
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        payload = {"events": [self._event_payload()]}

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        assert resp.status_code == 429

    async def test_batch_ingest_kafka_down_event_rejected(self, app):
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")
        device_id = uuid.uuid4()

        rows_result = MagicMock()
        rows_result.__iter__ = MagicMock(return_value=iter([(device_id,)]))
        session = _make_session(rows_result)
        redis = _make_redis()
        kafka = _make_kafka_producer(should_raise=True)

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        payload = {"events": [self._event_payload(device_id=device_id)]}

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        # Service responds with 202 but the event is rejected in results
        assert resp.status_code == 202
        body = resp.json()
        result = body["results"][0]
        assert result["status"] == "rejected"

    async def test_batch_ingest_empty_events_returns_422(self, app):
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")
        session = _make_session()
        redis = _make_redis()
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json={"events": []})
        app.dependency_overrides.clear()

        assert resp.status_code == 422

    async def test_batch_ingest_read_only_role_returns_403(self, app):
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="read_only")
        session = _make_session()
        redis = _make_redis()
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        payload = {"events": [self._event_payload()]}

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        assert resp.status_code == 403

    async def test_batch_ingest_unauthenticated_returns_401_or_403(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json={"events": [self._event_payload()]})
        assert resp.status_code in (401, 403)

    async def test_batch_ingest_redis_dedup_returns_duplicate(self, app):
        """Redis SETNX returns None → event is a duplicate, not rejected."""
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")
        device_id = uuid.uuid4()

        rows_result = MagicMock()
        rows_result.__iter__ = MagicMock(return_value=iter([(device_id,)]))
        session = _make_session(rows_result)
        # dedup_new=False → Redis SETNX returns None → duplicate
        redis = _make_redis(dedup_new=False)
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        payload = {"events": [self._event_payload(device_id=device_id)]}

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        assert resp.status_code == 202
        body = resp.json()
        assert body["duplicate"] == 1
        assert body["accepted"] == 0
        assert body["results"][0]["status"] == "duplicate"

    async def test_batch_ingest_partial_batch_savepoint_isolation(self, app):
        """
        Savepoint regression: when event 1 is accepted and event 2 is duplicate
        (PG IntegrityError), event 1 must remain accepted and committed.
        db.rollback() on event 2 must NOT destroy event 1.
        """
        from sqlalchemy.exc import IntegrityError as SAIntegrityError
        from app.database.session import get_db
        from app.database.redis import get_redis
        from app.kafka.producer import get_kafka_producer
        from app.api.dependencies.auth import get_current_user

        user = _make_user(role="write")
        device_id = uuid.uuid4()

        rows_result = MagicMock()
        rows_result.__iter__ = MagicMock(return_value=iter([(device_id,)]))

        # flush() raises IntegrityError on second call (event 2)
        flush_call_count = {"n": 0}
        async def _flush_side_effect():
            flush_call_count["n"] += 1
            if flush_call_count["n"] == 2:
                raise SAIntegrityError(None, None, Exception("unique violation"))

        session = _make_session(rows_result)
        session.flush = _flush_side_effect

        # begin_nested returns a ctx manager whose __aexit__ does NOT suppress exceptions
        nested_ctx = MagicMock()
        nested_ctx.__aenter__ = AsyncMock(return_value=None)
        nested_ctx.__aexit__ = AsyncMock(return_value=False)
        session.begin_nested = MagicMock(return_value=nested_ctx)

        redis = _make_redis()
        kafka = _make_kafka_producer()

        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)
        app.dependency_overrides[get_kafka_producer] = _kafka_override(kafka)
        app.dependency_overrides[get_current_user] = lambda: user

        event_id_1 = uuid.uuid4()
        event_id_2 = uuid.uuid4()
        payload = {"events": [
            self._event_payload(device_id=device_id),  # will be accepted
            self._event_payload(device_id=device_id),  # flush raises IntegrityError → duplicate
        ]}
        # Assign known event_ids for assertion
        payload["events"][0]["event_id"] = str(event_id_1)
        payload["events"][1]["event_id"] = str(event_id_2)

        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as ac:
            resp = await ac.post("/v1/events/batch", json=payload)
        app.dependency_overrides.clear()

        assert resp.status_code == 202, resp.text
        body = resp.json()
        # Event 1 accepted, event 2 duplicate
        assert body["accepted"] == 1, f"Expected accepted=1, got: {body}"
        assert body["duplicate"] == 1
        # Commit must have been called (not rolled back)
        session.commit.assert_awaited_once()
        # begin_nested must have been called twice (once per event that reached DB insert)
        assert session.begin_nested.call_count == 2
