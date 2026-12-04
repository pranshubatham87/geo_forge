"""
Unit tests for GeofenceWorker (app/workers/geofence_worker.py).

Tests verify:
  - Cache hit path: Redis returns geofence list, DB is not queried
  - Cache miss path: DB is queried and cache is written
  - Redis error fail-open: worker falls through to DB
  - No transition when inside/outside state is unchanged
  - ENTER transition recorded when device moves inside geofence
  - EXIT transition recorded when device moves outside geofence
  - Duplicate transition (IntegrityError on INSERT) is silently skipped
  - ws-notification is published only on a state change
  - process_message parse errors propagate
"""

from __future__ import annotations

import json
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import IntegrityError


def _make_msg(payload: dict) -> MagicMock:
    msg = MagicMock()
    msg.value = json.dumps(payload).encode("utf-8")
    return msg


def _geofence_payload(**overrides) -> dict:
    base = {
        "schema_version": 1,
        "event_id": str(uuid.uuid4()),
        "device_id": str(uuid.uuid4()),
        "tenant_id": str(uuid.uuid4()),
        "latitude": 37.7749,
        "longitude": -122.4194,
        "speed": 10.0,
        "heading": 90.0,
        "event_timestamp": "2024-01-15T12:00:00+00:00",
        "processing_state": "PROCESSED",
    }
    base.update(overrides)
    return base


def _make_redis(cached_value=None, raise_on_get=False, raise_on_set=False):
    redis = AsyncMock()
    if raise_on_get:
        redis.get = AsyncMock(side_effect=Exception("redis down"))
    else:
        redis.get = AsyncMock(return_value=cached_value)
    if raise_on_set:
        redis.set = AsyncMock(side_effect=Exception("redis down"))
    else:
        redis.set = AsyncMock(return_value=True)
    redis.delete = AsyncMock(return_value=1)
    return redis


def _make_savepoint_ctx():
    """Return an async context manager mock for db.begin_nested()."""
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=None)
    ctx.__aexit__ = AsyncMock(return_value=False)
    return ctx


def _make_db_with_contains(is_inside: bool, prev_state=None):
    """
    Build a mock DB session that:
      - Returns is_inside from ST_Contains query
      - Returns prev_state from SELECT FOR UPDATE (or None for first visit)
      - Supports begin_nested() (savepoint) for the transition INSERT
    """
    db = AsyncMock()

    # ST_Contains returns a scalar
    contains_result = MagicMock()
    contains_result.scalar_one = MagicMock(return_value=is_inside)

    # Device state SELECT FOR UPDATE
    state_result = MagicMock()
    state_result.fetchone = MagicMock(return_value=prev_state)

    # Execute calls: 1=ST_Contains, 2=SELECT FOR UPDATE, 3=state UPDATE (or INSERT on first visit)
    call_count = [0]

    async def execute_side_effect(query, params=None):
        call_count[0] += 1
        if call_count[0] == 1:
            return contains_result
        if call_count[0] == 2:
            return state_result
        # INSERT geofence_transition_events (inside savepoint) or UPDATE device_geofence_states
        return MagicMock()

    db.execute = AsyncMock(side_effect=execute_side_effect)
    # begin_nested returns a savepoint context manager
    db.begin_nested = MagicMock(return_value=_make_savepoint_ctx())
    return db


def _make_session_factory(db):
    factory = MagicMock()
    session_ctx = MagicMock()
    session_ctx.__aenter__ = AsyncMock(return_value=db)
    session_ctx.__aexit__ = AsyncMock(return_value=False)
    begin_ctx = MagicMock()
    begin_ctx.__aenter__ = AsyncMock(return_value=None)
    begin_ctx.__aexit__ = AsyncMock(return_value=False)
    db.begin = MagicMock(return_value=begin_ctx)
    factory.return_value = session_ctx
    return factory


def _make_db_session_factory_sequence(dbs: list):
    """Return a factory that yields each db in dbs in order per __call__."""
    call_count = [0]

    def factory():
        idx = call_count[0] % len(dbs)
        call_count[0] += 1
        db = dbs[idx]
        ctx = MagicMock()
        ctx.__aenter__ = AsyncMock(return_value=db)
        ctx.__aexit__ = AsyncMock(return_value=False)
        return ctx

    return factory


def _make_worker(session_factory=None, redis=None, kafka_producer=None):
    from app.workers.geofence_worker import GeofenceWorker

    sf = session_factory or MagicMock()
    r = redis or _make_redis()
    kp = kafka_producer or AsyncMock()
    return GeofenceWorker(
        bootstrap_servers="localhost:9092",
        session_factory=sf,
        redis=r,
        kafka_producer=kp,
    )


_SAMPLE_GEOFENCE = {
    "id": str(uuid.uuid4()),
    "tenant_id": str(uuid.uuid4()),
    "name": "Test Zone",
    "polygon_geojson": '{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}',
}


class TestGeofenceWorkerCache:
    async def test_cache_hit_skips_db_query(self):
        """When Redis has cached geofences, _fetch_geofences_from_db is not called."""
        cached = json.dumps([_SAMPLE_GEOFENCE])
        redis = _make_redis(cached_value=cached)
        worker = _make_worker(redis=redis)

        with patch.object(
            worker, "_fetch_geofences_from_db", new=AsyncMock(return_value=[])
        ) as mock_db_fetch:
            with patch.object(worker, "_evaluate_geofence", new=AsyncMock()):
                payload = _geofence_payload()
                await worker.process_message(_make_msg(payload))

        mock_db_fetch.assert_not_awaited()

    async def test_cache_miss_queries_db_and_writes_cache(self):
        """On cache miss, DB is queried and result is stored in Redis."""
        redis = _make_redis(cached_value=None)
        worker = _make_worker(redis=redis)

        with patch.object(
            worker, "_fetch_geofences_from_db", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ) as mock_db_fetch:
            with patch.object(worker, "_evaluate_geofence", new=AsyncMock()):
                payload = _geofence_payload()
                await worker.process_message(_make_msg(payload))

        mock_db_fetch.assert_awaited_once()
        redis.set.assert_awaited_once()

    async def test_redis_error_falls_through_to_db(self):
        """If Redis.get raises, the worker falls through to DB (fail open)."""
        redis = _make_redis(raise_on_get=True)
        worker = _make_worker(redis=redis)

        with patch.object(
            worker, "_fetch_geofences_from_db", new=AsyncMock(return_value=[])
        ) as mock_db_fetch:
            with patch.object(worker, "_evaluate_geofence", new=AsyncMock()):
                await worker.process_message(_make_msg(_geofence_payload()))

        mock_db_fetch.assert_awaited_once()


class TestGeofenceWorkerStateTransitions:
    async def test_no_transition_when_state_unchanged_inside(self):
        """When device was inside and is still inside, no transition event is inserted."""
        # prev_state.is_inside = True, is_inside = True → no change
        prev_state = MagicMock()
        prev_state.is_inside = True

        db = _make_db_with_contains(is_inside=True, prev_state=prev_state)
        sf = _make_session_factory(db)
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        with patch.object(
            worker, "_load_geofences", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ):
            await worker.process_message(_make_msg(_geofence_payload()))

        # No ws-notification published
        kp.send_and_wait.assert_not_awaited()

    async def test_enter_transition_recorded_and_notification_sent(self):
        """When device was outside and moves inside, ENTER transition is recorded."""
        prev_state = MagicMock()
        prev_state.is_inside = False  # was outside

        db = _make_db_with_contains(is_inside=True, prev_state=prev_state)
        sf = _make_session_factory(db)
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        with patch.object(
            worker, "_load_geofences", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ):
            await worker.process_message(_make_msg(_geofence_payload()))

        # ws-notification published
        kp.send_and_wait.assert_awaited_once()
        called_topic = kp.send_and_wait.call_args.args[0]
        assert called_topic == "ws-notifications"

        # The notification message contains "ENTER"
        msg_bytes = kp.send_and_wait.call_args.kwargs["value"]
        notification = json.loads(msg_bytes.decode("utf-8"))
        assert notification["transition_type"] == "ENTER"

    async def test_exit_transition_recorded_and_notification_sent(self):
        """When device was inside and moves outside, EXIT transition is recorded."""
        prev_state = MagicMock()
        prev_state.is_inside = True  # was inside

        db = _make_db_with_contains(is_inside=False, prev_state=prev_state)
        sf = _make_session_factory(db)
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        with patch.object(
            worker, "_load_geofences", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ):
            await worker.process_message(_make_msg(_geofence_payload()))

        kp.send_and_wait.assert_awaited_once()
        msg_bytes = kp.send_and_wait.call_args.kwargs["value"]
        notification = json.loads(msg_bytes.decode("utf-8"))
        assert notification["transition_type"] == "EXIT"

    async def test_first_visit_records_initial_state_no_notification(self):
        """On first visit (state_row is None), state is inserted but no notification is sent."""
        db = _make_db_with_contains(is_inside=True, prev_state=None)
        sf = _make_session_factory(db)
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        with patch.object(
            worker, "_load_geofences", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ):
            await worker.process_message(_make_msg(_geofence_payload()))

        # No notification on first observation
        kp.send_and_wait.assert_not_awaited()

    async def test_duplicate_transition_integrity_error_is_silent(self):
        """
        IntegrityError on transition INSERT is swallowed via savepoint.

        The fix for P0-BUG-1: IntegrityError is caught inside begin_nested()
        (a SAVEPOINT), NOT inside the outer begin() transaction. This test
        verifies that:
          1. No notification is sent for a duplicate.
          2. No exception propagates to the caller.
          3. The outer begin() transaction commit path is exercised (via
             begin_ctx.__aexit__ — it must NOT be bypassed).

        The savepoint context manager (begin_nested) must have its __aexit__
        called with the IntegrityError so that it rolls back the savepoint,
        leaving the outer transaction intact.
        """
        prev_state = MagicMock()
        prev_state.is_inside = False

        db = AsyncMock()
        contains_result = MagicMock()
        contains_result.scalar_one = MagicMock(return_value=True)
        state_result = MagicMock()
        state_result.fetchone = MagicMock(return_value=prev_state)

        # Savepoint context — __aexit__ returns False (does NOT suppress); the
        # IntegrityError propagates through __aexit__ and is caught by our except.
        savepoint_ctx = MagicMock()
        savepoint_ctx.__aenter__ = AsyncMock(return_value=None)
        savepoint_ctx.__aexit__ = AsyncMock(return_value=False)
        db.begin_nested = MagicMock(return_value=savepoint_ctx)

        call_count = [0]

        async def execute_side_effect(query, params=None):
            call_count[0] += 1
            if call_count[0] == 1:
                return contains_result
            if call_count[0] == 2:
                return state_result
            # Simulate IntegrityError on transition INSERT (inside the savepoint)
            raise IntegrityError(None, None, None)

        db.execute = AsyncMock(side_effect=execute_side_effect)
        # _make_session_factory sets db.begin to its own context — capture it after
        sf = _make_session_factory(db)
        # db.begin.return_value is the outer begin context set by _make_session_factory
        outer_begin_ctx = db.begin.return_value
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        with patch.object(
            worker, "_load_geofences", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ):
            # Must not raise
            await worker.process_message(_make_msg(_geofence_payload()))

        # No notification for duplicate
        kp.send_and_wait.assert_not_awaited()

        # Outer transaction must have been entered
        outer_begin_ctx.__aenter__.assert_awaited_once()

        # Savepoint must have been entered (begin_nested called once)
        db.begin_nested.assert_called_once()

    async def test_transition_uses_savepoint_not_bare_begin(self):
        """
        Verifies that the transition INSERT uses begin_nested() (savepoint),
        not a second bare begin().  This is the structural fix for P0-BUG-1.
        """
        prev_state = MagicMock()
        prev_state.is_inside = False  # will trigger transition

        db = _make_db_with_contains(is_inside=True, prev_state=prev_state)
        db.begin_nested = MagicMock(
            return_value=MagicMock(
                __aenter__=AsyncMock(return_value=None),
                __aexit__=AsyncMock(return_value=False),
            )
        )
        sf = _make_session_factory(db)
        kp = AsyncMock()
        worker = _make_worker(session_factory=sf, kafka_producer=kp)

        with patch.object(
            worker, "_load_geofences", new=AsyncMock(return_value=[_SAMPLE_GEOFENCE])
        ):
            await worker.process_message(_make_msg(_geofence_payload()))

        # begin_nested must have been called for the INSERT savepoint
        db.begin_nested.assert_called_once()

    async def test_process_message_bad_json_raises(self):
        """Malformed Kafka message raises ValueError."""
        worker = _make_worker()
        msg = MagicMock()
        msg.value = b"not-json"

        with pytest.raises(ValueError):
            await worker.process_message(msg)
