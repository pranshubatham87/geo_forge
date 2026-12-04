"""Prometheus metric singletons — created once at module import."""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

location_events_total = Counter(
    "geostream_location_events_total",
    "Total location events processed by the geo worker",
    ["tenant_id"],
)

geofence_transitions_total = Counter(
    "geostream_geofence_transitions_total",
    "Total geofence transition events produced",
    ["tenant_id", "transition_type"],
)

active_ws_connections = Gauge(
    "geostream_active_ws_connections",
    "Currently active WebSocket connections across all tenants",
)

replay_jobs_total = Counter(
    "geostream_replay_jobs_total",
    "Total replay jobs by final status",
    ["status"],
)

http_requests_total = Counter(
    "geostream_http_requests_total",
    "Total HTTP requests handled",
    ["method", "path", "status_code"],
)

http_request_duration_seconds = Histogram(
    "geostream_http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "path"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)
