"""Unit tests for app/api/schemas/event.py — no infrastructure required."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta

import pytest


def _now() -> datetime:
    return datetime.now(tz=UTC)


def _make_event(**overrides):
    defaults = {
        "event_id": str(uuid.uuid4()),
        "device_id": str(uuid.uuid4()),
        "latitude": 37.7749,
        "longitude": -122.4194,
        "event_timestamp": (_now() - timedelta(seconds=10)).isoformat(),
    }
    defaults.update(overrides)
    return defaults


class TestLocationEventSchemaValidation:
    def test_valid_event_parses(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        data = _make_event()
        e = LocationEventSchema.model_validate(data)
        assert e.latitude == 37.7749

    def test_latitude_out_of_range_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        with pytest.raises(ValidationError, match="latitude"):
            LocationEventSchema.model_validate(_make_event(latitude=91.0))

    def test_latitude_min_boundary(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        e = LocationEventSchema.model_validate(_make_event(latitude=-90.0))
        assert e.latitude == -90.0

    def test_latitude_max_boundary(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        e = LocationEventSchema.model_validate(_make_event(latitude=90.0))
        assert e.latitude == 90.0

    def test_longitude_out_of_range_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        with pytest.raises(ValidationError, match="longitude"):
            LocationEventSchema.model_validate(_make_event(longitude=181.0))

    def test_longitude_min_boundary(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        e = LocationEventSchema.model_validate(_make_event(longitude=-180.0))
        assert e.longitude == -180.0

    def test_speed_negative_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        with pytest.raises(ValidationError):
            LocationEventSchema.model_validate(_make_event(speed=-1.0))

    def test_speed_exceeds_max_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        with pytest.raises(ValidationError):
            LocationEventSchema.model_validate(_make_event(speed=601.0))

    def test_heading_out_of_range_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        with pytest.raises(ValidationError):
            LocationEventSchema.model_validate(_make_event(heading=361.0))

    def test_heading_zero_allowed(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        e = LocationEventSchema.model_validate(_make_event(heading=0.0))
        assert e.heading == 0.0

    def test_heading_360_allowed(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        e = LocationEventSchema.model_validate(_make_event(heading=360.0))
        assert e.heading == 360.0

    def test_missing_timezone_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        naive_ts = "2024-01-01T12:00:00"  # no timezone
        with pytest.raises(ValidationError, match="timezone"):
            LocationEventSchema.model_validate(_make_event(event_timestamp=naive_ts))

    def test_future_timestamp_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import LocationEventSchema

        future = (_now() + timedelta(minutes=5)).isoformat()
        with pytest.raises(ValidationError, match="future"):
            LocationEventSchema.model_validate(_make_event(event_timestamp=future))

    def test_timestamp_within_30s_skew_allowed(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        # 20 seconds in the future is within the 30s skew tolerance
        slightly_future = (_now() + timedelta(seconds=20)).isoformat()
        e = LocationEventSchema.model_validate(_make_event(event_timestamp=slightly_future))
        assert e.event_timestamp is not None

    def test_optional_fields_default_to_none(self, valid_env):
        from app.api.schemas.event import LocationEventSchema

        e = LocationEventSchema.model_validate(_make_event())
        assert e.speed is None
        assert e.heading is None


class TestBatchIngestRequestValidation:
    def test_empty_events_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import BatchIngestRequest

        with pytest.raises(ValidationError):
            BatchIngestRequest.model_validate({"events": []})

    def test_single_event_accepted(self, valid_env):
        from app.api.schemas.event import BatchIngestRequest

        data = {"events": [_make_event()]}
        req = BatchIngestRequest.model_validate(data)
        assert len(req.events) == 1

    def test_batch_exceeds_max_size_rejected(self, valid_env):
        from pydantic import ValidationError

        from app.api.schemas.event import BatchIngestRequest
        from app.core.config import get_settings

        limit = get_settings().MAX_BATCH_SIZE
        events = [_make_event(event_id=str(uuid.uuid4())) for _ in range(limit + 1)]
        with pytest.raises(ValidationError, match="[Mm]aximum"):
            BatchIngestRequest.model_validate({"events": events})

    def test_batch_at_max_size_accepted(self, valid_env):
        from app.api.schemas.event import BatchIngestRequest
        from app.core.config import get_settings

        limit = get_settings().MAX_BATCH_SIZE
        events = [_make_event(event_id=str(uuid.uuid4())) for _ in range(limit)]
        req = BatchIngestRequest.model_validate({"events": events})
        assert len(req.events) == limit
