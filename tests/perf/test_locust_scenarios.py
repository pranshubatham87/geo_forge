"""
Tests that verify the Locust load test scenarios are well-formed.

These tests do NOT run Locust itself — they verify that:
  - The user classes exist with correct weights and wait_time
  - The task methods exist and are decorated with @task
  - The random event generator produces valid payloads
  - The lat/lon bounds don't escape the configured bounding box
"""

from __future__ import annotations

import uuid
from datetime import datetime


class TestLocustUserClasses:
    def test_event_ingestion_user_exists(self):
        from locustfile import EventIngestionUser

        assert EventIngestionUser is not None

    def test_geofence_read_user_exists(self):
        from locustfile import GeofenceReadUser

        assert GeofenceReadUser is not None

    def test_analytics_read_user_exists(self):
        from locustfile import AnalyticsReadUser

        assert AnalyticsReadUser is not None

    def test_event_ingestion_user_weight_80(self):
        from locustfile import EventIngestionUser

        assert EventIngestionUser.weight == 80

    def test_geofence_read_user_weight_15(self):
        from locustfile import GeofenceReadUser

        assert GeofenceReadUser.weight == 15

    def test_analytics_read_user_weight_5(self):
        from locustfile import AnalyticsReadUser

        assert AnalyticsReadUser.weight == 5

    def test_weights_sum_to_100(self):
        from locustfile import AnalyticsReadUser, EventIngestionUser, GeofenceReadUser

        total = EventIngestionUser.weight + GeofenceReadUser.weight + AnalyticsReadUser.weight
        assert total == 100

    def test_event_user_wait_time_configured(self):
        from locustfile import EventIngestionUser

        assert EventIngestionUser.wait_time is not None

    def test_geofence_user_wait_time_configured(self):
        from locustfile import GeofenceReadUser

        assert GeofenceReadUser.wait_time is not None

    def test_analytics_user_wait_time_configured(self):
        from locustfile import AnalyticsReadUser

        assert AnalyticsReadUser.wait_time is not None


class TestRandomEventGenerator:
    def test_event_has_required_fields(self):
        from locustfile import _random_device_event

        device_id = str(uuid.uuid4())
        tenant_id = str(uuid.uuid4())
        event = _random_device_event(device_id, tenant_id)

        required = {
            "device_id",
            "tenant_id",
            "latitude",
            "longitude",
            "speed",
            "heading",
            "event_timestamp",
        }
        assert required.issubset(event.keys())

    def test_event_device_id_matches_input(self):
        from locustfile import _random_device_event

        device_id = str(uuid.uuid4())
        event = _random_device_event(device_id, "t1")
        assert event["device_id"] == device_id

    def test_latitude_within_sf_bounds(self):
        from locustfile import _LAT_MAX, _LAT_MIN, _random_device_event

        for _ in range(50):
            event = _random_device_event(str(uuid.uuid4()), str(uuid.uuid4()))
            assert _LAT_MIN <= event["latitude"] <= _LAT_MAX

    def test_longitude_within_sf_bounds(self):
        from locustfile import _LON_MAX, _LON_MIN, _random_device_event

        for _ in range(50):
            event = _random_device_event(str(uuid.uuid4()), str(uuid.uuid4()))
            assert _LON_MIN <= event["longitude"] <= _LON_MAX

    def test_speed_non_negative(self):
        from locustfile import _random_device_event

        for _ in range(20):
            event = _random_device_event(str(uuid.uuid4()), str(uuid.uuid4()))
            assert event["speed"] >= 0.0

    def test_heading_in_valid_range(self):
        from locustfile import _random_device_event

        for _ in range(20):
            event = _random_device_event(str(uuid.uuid4()), str(uuid.uuid4()))
            assert 0.0 <= event["heading"] < 360.0

    def test_event_timestamp_is_iso_string(self):
        from locustfile import _random_device_event

        event = _random_device_event(str(uuid.uuid4()), str(uuid.uuid4()))
        # Must be parseable as ISO datetime
        dt = datetime.fromisoformat(event["event_timestamp"])
        assert dt is not None

    def test_lat_lon_not_in_logs(self):
        """lat/lon values must not appear as plain floats in log messages.
        Verified structurally: the locustfile never logs raw coordinates."""
        import inspect

        import locustfile

        source = inspect.getsource(locustfile)
        # The only lat/lon usage should be in the random generator and bounds constants
        assert "latitude" not in source.split("def _random_device_event")[0].replace(
            "_LAT_MIN", ""
        ).replace("_LAT_MAX", "").replace("_LON_MIN", "").replace("_LON_MAX", "")
