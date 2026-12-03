"""
GeoStream Load Test — Locust configuration.

Simulates 100,000 device event submissions at sustained throughput.

Usage:
  locust -f locustfile.py --host=http://localhost:8000 --users=500 --spawn-rate=50

Environment variables (optional):
  LOCUST_API_EMAIL     — tenant admin email (default: loadtest@geostream.io)
  LOCUST_API_PASSWORD  — tenant admin password (default: LoadTest#2024!)

Scenarios:
  - EventIngestionUser  (weight=80)  — POST /v1/events/batch  (primary load)
  - GeofenceReadUser    (weight=15)  — GET  /v1/geofences      (read traffic)
  - AnalyticsReadUser   (weight=5)   — GET  /v1/analytics/*    (analytics)
"""
from __future__ import annotations

import json
import os
import random
import uuid
from datetime import datetime, timezone

from locust import HttpUser, TaskSet, between, task

_API_EMAIL = os.getenv("LOCUST_API_EMAIL", "loadtest@geostream.io")
_API_PASSWORD = os.getenv("LOCUST_API_PASSWORD", "LoadTest#2024!")

# San Francisco bounding box — realistic device positions
_LAT_MIN, _LAT_MAX = 37.70, 37.84
_LON_MIN, _LON_MAX = -122.52, -122.35

# Shared state: auth token obtained once per user
_access_token: str | None = None


def _random_device_event(device_id: str, tenant_id: str) -> dict:
    return {
        "device_id": device_id,
        "tenant_id": tenant_id,
        "latitude": round(random.uniform(_LAT_MIN, _LAT_MAX), 6),
        "longitude": round(random.uniform(_LON_MIN, _LON_MAX), 6),
        "speed": round(random.uniform(0.0, 120.0), 2),
        "heading": round(random.uniform(0.0, 359.9), 1),
        "event_timestamp": datetime.now(tz=timezone.utc).isoformat(),
        "metadata": {},
    }


class EventIngestionTasks(TaskSet):
    """High-throughput event ingestion: POST /v1/events/batch."""

    def on_start(self):
        self._device_ids = [str(uuid.uuid4()) for _ in range(50)]
        self._tenant_id = str(uuid.uuid4())
        self._login()

    def _login(self):
        resp = self.client.post(
            "/v1/auth/token",
            data={"username": _API_EMAIL, "password": _API_PASSWORD},
            name="/v1/auth/token [login]",
        )
        if resp.status_code == 200:
            self.client.headers["Authorization"] = f"Bearer {resp.json()['access_token']}"

    @task(10)
    def ingest_single_event(self):
        device_id = random.choice(self._device_ids)
        event = _random_device_event(device_id, self._tenant_id)
        self.client.post(
            "/v1/events",
            json=event,
            name="/v1/events [single]",
        )

    @task(5)
    def ingest_batch_events(self):
        batch_size = random.randint(5, 50)
        device_id = random.choice(self._device_ids)
        events = [_random_device_event(device_id, self._tenant_id) for _ in range(batch_size)]
        self.client.post(
            "/v1/events/batch",
            json={"events": events},
            name="/v1/events/batch",
        )

    @task(1)
    def get_device_location(self):
        device_id = random.choice(self._device_ids)
        self.client.get(
            f"/v1/devices/{device_id}/location",
            name="/v1/devices/{id}/location",
        )


class GeofenceReadTasks(TaskSet):
    """Read-heavy geofence queries."""

    def on_start(self):
        self._tenant_id = str(uuid.uuid4())
        self._login()

    def _login(self):
        resp = self.client.post(
            "/v1/auth/token",
            data={"username": _API_EMAIL, "password": _API_PASSWORD},
            name="/v1/auth/token [login]",
        )
        if resp.status_code == 200:
            self.client.headers["Authorization"] = f"Bearer {resp.json()['access_token']}"

    @task(3)
    def list_geofences(self):
        self.client.get("/v1/geofences", name="/v1/geofences [list]")

    @task(1)
    def get_geofence_detail(self):
        # Uses a placeholder UUID — expects 404 in load test environment
        fake_id = str(uuid.uuid4())
        with self.client.get(
            f"/v1/geofences/{fake_id}",
            name="/v1/geofences/{id}",
            catch_response=True,
        ) as resp:
            if resp.status_code in (200, 404):
                resp.success()


class AnalyticsReadTasks(TaskSet):
    """Analytics endpoint read load."""

    def on_start(self):
        self._login()

    def _login(self):
        resp = self.client.post(
            "/v1/auth/token",
            data={"username": _API_EMAIL, "password": _API_PASSWORD},
            name="/v1/auth/token [login]",
        )
        if resp.status_code == 200:
            self.client.headers["Authorization"] = f"Bearer {resp.json()['access_token']}"

    @task(2)
    def get_heatmap(self):
        from datetime import timedelta
        now = datetime.now(tz=timezone.utc)
        start = (now - timedelta(hours=1)).isoformat()
        self.client.get(
            f"/v1/analytics/heatmap?start_time={start}&end_time={now.isoformat()}&resolution=7",
            name="/v1/analytics/heatmap",
        )

    @task(1)
    def get_processing_lag(self):
        from datetime import timedelta
        now = datetime.now(tz=timezone.utc)
        start = (now - timedelta(hours=1)).isoformat()
        self.client.get(
            f"/v1/analytics/processing-lag?start_time={start}&end_time={now.isoformat()}",
            name="/v1/analytics/processing-lag",
        )


class EventIngestionUser(HttpUser):
    """Primary load user — 80% of traffic, event ingestion."""
    weight = 80
    wait_time = between(0.1, 0.5)
    tasks = [EventIngestionTasks]


class GeofenceReadUser(HttpUser):
    """Read-only geofence user — 15% of traffic."""
    weight = 15
    wait_time = between(0.5, 2.0)
    tasks = [GeofenceReadTasks]


class AnalyticsReadUser(HttpUser):
    """Analytics user — 5% of traffic."""
    weight = 5
    wait_time = between(1.0, 5.0)
    tasks = [AnalyticsReadTasks]
