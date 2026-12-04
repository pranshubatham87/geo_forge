"""
Prometheus metrics for GeoStream.

All metrics are module-level singletons created at import time. Callers
increment/observe them directly:

    from app.observability.metrics import events_accepted_total
    events_accepted_total.inc()

The /metrics endpoint is a Prometheus ASGI app mounted in create_app().
"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

# ── Ingestion ─────────────────────────────────────────────────────────────────

events_received_total = Counter(
    "geostream_events_received_total",
    "Total location events received by the ingestion API",
    ["tenant_id"],
)

events_accepted_total = Counter(
    "geostream_events_accepted_total",
    "Location events durably accepted (written to Kafka)",
)

events_rejected_total = Counter(
    "geostream_events_rejected_total",
    "Location events rejected at ingestion",
    ["reason"],
)

duplicate_events_total = Counter(
    "geostream_duplicate_events_total",
    "Duplicate events detected and skipped",
)

ingestion_batch_size = Histogram(
    "geostream_ingestion_batch_size",
    "Size of event ingestion batches",
    buckets=[1, 5, 10, 50, 100, 250, 500, 1000],
)

# ── Kafka workers ─────────────────────────────────────────────────────────────

messages_processed_total = Counter(
    "geostream_messages_processed_total",
    "Kafka messages successfully processed",
    ["worker"],
)

processing_failures_total = Counter(
    "geostream_processing_failures_total",
    "Kafka messages that failed processing",
    ["worker"],
)

# ── Geospatial ────────────────────────────────────────────────────────────────

geofence_transitions_total = Counter(
    "geostream_geofence_transitions_total",
    "Geofence entry/exit transitions recorded",
    ["transition_type"],
)

point_in_polygon_latency_seconds = Histogram(
    "geostream_point_in_polygon_latency_seconds",
    "ST_Contains query latency",
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
)

# ── HTTP ──────────────────────────────────────────────────────────────────────

request_latency_seconds = Histogram(
    "geostream_request_latency_seconds",
    "HTTP request latency by method, endpoint and status code",
    ["method", "endpoint", "status"],
    buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0],
)

worker_processing_latency_seconds = Histogram(
    "geostream_worker_processing_latency_seconds",
    "Per-message processing latency for each worker",
    ["worker"],
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0],
)

# ── WebSocket ─────────────────────────────────────────────────────────────────

ws_active_connections = Gauge(
    "geostream_ws_active_connections",
    "Number of currently active WebSocket connections",
)

ws_messages_delivered_total = Counter(
    "geostream_ws_messages_delivered_total",
    "WebSocket messages successfully delivered to clients",
)

ws_messages_dropped_total = Counter(
    "geostream_ws_messages_dropped_total",
    "WebSocket messages dropped (client disconnected or slow)",
)

# ── Database ──────────────────────────────────────────────────────────────────

db_query_latency_seconds = Histogram(
    "geostream_db_query_latency_seconds",
    "Database query latency",
    ["operation"],
    buckets=[0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0],
)

db_transaction_failures_total = Counter(
    "geostream_db_transaction_failures_total",
    "Database transaction failures",
)

# ── Replay ────────────────────────────────────────────────────────────────────

replay_events_processed_total = Counter(
    "geostream_replay_events_processed_total",
    "Events processed by the replay worker",
)

replay_jobs_completed_total = Counter(
    "geostream_replay_jobs_completed_total",
    "Replay jobs completed successfully",
)

replay_jobs_failed_total = Counter(
    "geostream_replay_jobs_failed_total",
    "Replay jobs that failed or were interrupted",
)


def get_metrics_app():
    """Return a Prometheus ASGI app to mount at /metrics."""
    return make_asgi_app()


def setup_metrics() -> None:
    """Initialize metrics that need explicit setup. Currently a no-op — all metrics
    are created at module import time as module-level singletons."""
    pass
