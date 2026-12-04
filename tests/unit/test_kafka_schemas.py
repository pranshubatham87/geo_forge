"""Unit tests for app/kafka/schemas.py — pure serialization, no infrastructure."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime


class TestBuildLocationEventMessage:
    def _build(self, **overrides):
        from app.kafka.schemas import build_location_event_message

        defaults = dict(
            event_id=uuid.uuid4(),
            device_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            latitude=37.7749,
            longitude=-122.4194,
            speed=55.0,
            heading=180.0,
            event_timestamp=datetime(2024, 1, 15, 12, 0, 0, tzinfo=UTC),
            ingested_at=datetime(2024, 1, 15, 12, 0, 1, tzinfo=UTC),
            processing_state="DURABLY_ACCEPTED",
        )
        defaults.update(overrides)
        return build_location_event_message(**defaults)

    def test_returns_valid_json_string(self):
        raw = self._build()
        assert isinstance(raw, str)
        parsed = json.loads(raw)
        assert isinstance(parsed, dict)

    def test_schema_version_is_1(self):
        parsed = json.loads(self._build())
        assert parsed["schema_version"] == 1

    def test_event_id_is_string_uuid(self):
        event_id = uuid.uuid4()
        parsed = json.loads(self._build(event_id=event_id))
        assert parsed["event_id"] == str(event_id)

    def test_device_id_is_string_uuid(self):
        device_id = uuid.uuid4()
        parsed = json.loads(self._build(device_id=device_id))
        assert parsed["device_id"] == str(device_id)

    def test_coordinates_preserved(self):
        parsed = json.loads(self._build(latitude=51.5074, longitude=-0.1278))
        assert parsed["latitude"] == 51.5074
        assert parsed["longitude"] == -0.1278

    def test_optional_fields_null_when_none(self):
        parsed = json.loads(self._build(speed=None, heading=None))
        assert parsed["speed"] is None
        assert parsed["heading"] is None

    def test_processing_state_preserved(self):
        parsed = json.loads(self._build(processing_state="LATE"))
        assert parsed["processing_state"] == "LATE"

    def test_timestamps_are_iso_strings(self):
        ts = datetime(2024, 6, 1, 8, 30, 0, tzinfo=UTC)
        parsed = json.loads(self._build(event_timestamp=ts, ingested_at=ts))
        assert isinstance(parsed["event_timestamp"], str)
        assert isinstance(parsed["ingested_at"], str)
        # Must be parseable back to datetime
        dt = datetime.fromisoformat(parsed["event_timestamp"])
        assert dt == ts

    def test_all_required_fields_present(self):
        parsed = json.loads(self._build())
        required = {
            "schema_version",
            "event_id",
            "device_id",
            "tenant_id",
            "latitude",
            "longitude",
            "speed",
            "heading",
            "event_timestamp",
            "ingested_at",
            "processing_state",
        }
        assert required.issubset(set(parsed.keys()))


class TestParseLocationEventMessage:
    def _round_trip(self, **overrides):
        from app.kafka.schemas import build_location_event_message, parse_location_event_message

        raw = build_location_event_message(
            event_id=uuid.uuid4(),
            device_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            latitude=37.7749,
            longitude=-122.4194,
            speed=None,
            heading=None,
            event_timestamp=datetime(2024, 1, 15, 12, tzinfo=UTC),
            ingested_at=datetime(2024, 1, 15, 12, 0, 1, tzinfo=UTC),
            processing_state="DURABLY_ACCEPTED",
            **overrides,
        )
        return parse_location_event_message(raw)

    def test_roundtrip_returns_dict(self):
        result = self._round_trip()
        assert isinstance(result, dict)

    def test_roundtrip_preserves_event_id(self):
        event_id = uuid.uuid4()
        raw_msg = __import__(
            "app.kafka.schemas", fromlist=["build_location_event_message"]
        ).build_location_event_message(
            event_id=event_id,
            device_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            latitude=0.0,
            longitude=0.0,
            speed=None,
            heading=None,
            event_timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ingested_at=datetime(2024, 1, 1, tzinfo=UTC),
            processing_state="DURABLY_ACCEPTED",
        )
        from app.kafka.schemas import parse_location_event_message

        result = parse_location_event_message(raw_msg)
        assert result["event_id"] == str(event_id)

    def test_accepts_bytes_input(self):
        from app.kafka.schemas import build_location_event_message, parse_location_event_message

        raw = build_location_event_message(
            event_id=uuid.uuid4(),
            device_id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            latitude=0.0,
            longitude=0.0,
            speed=None,
            heading=None,
            event_timestamp=datetime(2024, 1, 1, tzinfo=UTC),
            ingested_at=datetime(2024, 1, 1, tzinfo=UTC),
            processing_state="DURABLY_ACCEPTED",
        )
        result = parse_location_event_message(raw.encode("utf-8"))
        assert "event_id" in result

    def test_invalid_json_raises_value_error(self):
        import pytest

        from app.kafka.schemas import parse_location_event_message

        with pytest.raises(ValueError, match="Invalid JSON"):
            parse_location_event_message("not json at all {{{")

    def test_missing_required_field_raises_value_error(self):
        import pytest

        from app.kafka.schemas import parse_location_event_message

        incomplete = json.dumps({"event_id": str(uuid.uuid4()), "schema_version": 1})
        with pytest.raises(ValueError, match="missing required fields"):
            parse_location_event_message(incomplete)
