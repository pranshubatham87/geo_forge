"""Tests for the Prometheus /metrics endpoint."""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


def _make_metrics_app() -> FastAPI:
    from app.api.routes.metrics import router
    app = FastAPI()
    app.include_router(router)
    return app


class TestMetricsEndpoint:
    def setup_method(self):
        self.client = TestClient(_make_metrics_app())

    def test_metrics_returns_200(self):
        resp = self.client.get("/metrics")
        assert resp.status_code == 200

    def test_metrics_content_type_is_prometheus(self):
        resp = self.client.get("/metrics")
        assert "text/plain" in resp.headers["content-type"]

    def test_metrics_body_is_non_empty(self):
        resp = self.client.get("/metrics")
        assert len(resp.content) > 0

    def test_metrics_contains_python_gc_objects(self):
        # prometheus_client always exposes python_gc_objects_collected_total
        resp = self.client.get("/metrics")
        assert b"python_gc_objects_collected_total" in resp.content

    def test_location_events_counter_exported(self):
        from app.core.metrics import location_events_total
        location_events_total.labels(tenant_id="test-tenant").inc()
        resp = self.client.get("/metrics")
        assert b"geostream_location_events_total" in resp.content

    def test_geofence_transitions_counter_exported(self):
        from app.core.metrics import geofence_transitions_total
        geofence_transitions_total.labels(tenant_id="t1", transition_type="ENTER").inc()
        resp = self.client.get("/metrics")
        assert b"geostream_geofence_transitions_total" in resp.content

    def test_active_ws_connections_gauge_exported(self):
        from app.core.metrics import active_ws_connections
        active_ws_connections.set(5)
        resp = self.client.get("/metrics")
        assert b"geostream_active_ws_connections" in resp.content

    def test_replay_jobs_counter_exported(self):
        from app.core.metrics import replay_jobs_total
        replay_jobs_total.labels(status="COMPLETED").inc()
        resp = self.client.get("/metrics")
        assert b"geostream_replay_jobs_total" in resp.content

    def test_http_requests_counter_exported(self):
        from app.core.metrics import http_requests_total
        http_requests_total.labels(method="GET", path="/v1/devices", status_code="200").inc()
        resp = self.client.get("/metrics")
        assert b"geostream_http_requests_total" in resp.content

    def test_http_duration_histogram_exported(self):
        from app.core.metrics import http_request_duration_seconds
        http_request_duration_seconds.labels(method="POST", path="/v1/events").observe(0.05)
        resp = self.client.get("/metrics")
        assert b"geostream_http_request_duration_seconds" in resp.content


class TestMetricsNotInOpenAPISchema:
    def test_metrics_route_excluded_from_docs(self):
        from app.api.routes.metrics import router
        from fastapi import FastAPI
        app = FastAPI()
        app.include_router(router)
        schema = app.openapi()
        assert "/metrics" not in schema.get("paths", {})
