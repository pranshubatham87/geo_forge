# GeoStream Architecture

## Overview

GeoStream is a real-time geospatial data-processing engine built on a distributed, event-driven architecture. The system is designed around independently deployable components with clearly defined responsibility and failure boundaries.

The core design principle is **separation of ingestion from processing**. Kafka is not used merely as a transport layer; it is the durable boundary between event acceptance and event processing. An event is acknowledged to a client only after it has been safely committed to Kafka. Processing happens asynchronously downstream.

---

## Component Responsibilities

### 1. API Gateway (FastAPI)

**Purpose:** Single external entry point.

**Responsibilities:**
- Authenticate and authorize all inbound requests.
- Validate request payloads using Pydantic 2.
- Publish location events to Kafka after validation.
- Serve synchronous read queries from PostgreSQL/Redis.
- Manage WebSocket lifecycle.
- Expose health and readiness endpoints.
- Enforce rate limiting.
- Inject request correlation IDs.

**Does NOT:**
- Process events directly.
- Own analytical state.
- Run geospatial calculations in the request path.

**Owns:**
- Authentication state (JWT issuance, validation).
- WebSocket connection registry (Redis-backed).
- Stuck-job detection: a background task running in the API process polls `replay_jobs` every 60 seconds for jobs in `RUNNING` state with `last_checkpoint_at < now() - stuck_job_timeout_seconds` (default 300s) and transitions them to `INTERRUPTED`. The `INTERRUPTED` state is terminal from the API perspective; the client must re-trigger the replay.

---

### 2. Geospatial Processing Worker

**Purpose:** Consumes location events and maintains device state.

**Responsibilities:**
- Consume from `location-events` Kafka topic.
- Deduplicate events using PostgreSQL unique constraints.
- Apply event-time ordering per device.
- Persist individual location events to `location_events` table.
- Update `latest_device_locations` table (upsert, timestamp-guarded).
- Publish processed events to `geofence-events` and `analytics-events` topics.
- Emit metrics for processing latency.

**Failure boundary:** Worker crash → Kafka redelivers unacknowledged events → idempotent processing via unique constraints.

---

### 3. Geofence Processing Worker

**Purpose:** Detects device-geofence boundary crossings.

**Responsibilities:**
- Consume from `geofence-events` Kafka topic.
- Load geofences from PostGIS.
- Run point-in-polygon for each relevant event.
- Compare current position against `device_geofence_state` table.
- Emit transition records to `geofence_transition_events` table when state changes.
- Publish WebSocket notifications to `ws-notifications` Kafka topic.

**State model:**
- State tracked per (device_id, geofence_id) pair.
- State transitions are idempotent: detected via current DB state before writing inside an atomic transaction with `SELECT FOR UPDATE`.

**Geofence cache (Redis):**
- Key: `geofences:{tenant_id}` → list of active geofences as serialized GeoJSON.
- TTL: 30 seconds.
- **Invalidation:** The API Gateway explicitly deletes the key `geofences:{tenant_id}` on every `POST /v1/geofences`, `PUT /v1/geofences/{id}`, and `DELETE /v1/geofences/{id}` before returning the response. This ensures the geofence worker picks up the new state within at most 30 seconds (the TTL fallback if the invalidation is not received). Cache invalidation failure (e.g., Redis unavailable) is non-fatal: the worker will read stale data for at most TTL duration, then re-fetch from the DB on the next cache miss.

---

### 4. Analytics Aggregation Worker

**Purpose:** Maintains time-window-based spatial analytics.

**Responsibilities:**
- Consume from `analytics-events` Kafka topic.
- Aggregate into H3 hex cells for heatmap data.
- Maintain time-window counters in `spatial_aggregations` table.
- Handle late events with configurable allowed_lateness.
- Update `processing_windows` state.
- Cache hot aggregations in Redis.

---

### 5. Replay Worker

**Purpose:** Re-processes historical events in isolation.

**Responsibilities:**
- Receive replay jobs from `replay-events` Kafka topic.
- Read historical events from `location_events` table within specified time range.
- Process through isolated replay pipeline.
- Write to replay-scoped output tables.
- Track progress in `replay_jobs` table (durable, survives restarts).
- Never mutate live analytical state.

---

### 6. WebSocket Delivery Component (embedded in API process)

**Purpose:** Push live updates to authorized clients.

**Responsibilities:**
- Accept authenticated WebSocket connections.
- Manage subscriptions (devices, geofences, regions) per tenant.
- Consume from `ws-notifications` Kafka topic.
- Filter and route messages to relevant connected clients.
- Enforce outbound queue limits (backpressure per connection).
- Detect slow clients, disconnect gracefully.
- Maintain heartbeat.

**Decision: Embedded in API process initially.**
Rationale: Avoids complex coordination for subscription state in Phase 1–7. When horizontal scaling is required, subscriptions must move to Redis pub/sub. This is documented in the scaling section. The switch is mechanical and does not break the external contract.

---

### 7. Infrastructure Services

| Service        | Role                                              |
|----------------|---------------------------------------------------|
| PostgreSQL 16  | Primary relational store with PostGIS 3.4         |
| Kafka (KRaft)  | Durable event stream                              |
| Redis 7        | Caching, rate limiting, WebSocket session state   |
| Prometheus     | Metrics collection                                |
| Grafana        | Dashboards and alerting                           |
| Nginx          | Reverse proxy, TLS termination                    |

---

## Component Dependency Graph

```mermaid
graph TD
    Client[Client / Device] -->|HTTPS| Nginx
    Nginx -->|Proxy| API[API Gateway\nFastAPI]

    API -->|Publish| Kafka[(Apache Kafka)]
    API -->|Read / Write| PG[(PostgreSQL\n+ PostGIS)]
    API -->|Cache reads| Redis[(Redis)]
    API <-->|WebSocket| Client

    Kafka -->|location-events| GeoWorker[Geospatial\nProcessing Worker]
    Kafka -->|geofence-events| GeoFenceWorker[Geofence\nProcessing Worker]
    Kafka -->|analytics-events| AnalyticsWorker[Analytics\nAggregation Worker]
    Kafka -->|replay-events| ReplayWorker[Replay Worker]
    Kafka -->|ws-notifications| API

    GeoWorker --> PG
    GeoWorker -->|geofence-events| Kafka
    GeoWorker -->|analytics-events| Kafka

    GeoFenceWorker --> PG
    GeoFenceWorker --> Redis
    GeoFenceWorker -->|ws-notifications| Kafka

    AnalyticsWorker --> PG
    AnalyticsWorker --> Redis

    ReplayWorker --> PG

    Prometheus -->|Scrape| API
    Prometheus -->|Scrape| GeoWorker
    Prometheus -->|Scrape| GeoFenceWorker
    Prometheus -->|Scrape| AnalyticsWorker
    Grafana --> Prometheus
```

---

## Kafka Topic Design

| Topic                  | Partitions | Retention     | Key           | Purpose                              |
|------------------------|------------|---------------|---------------|--------------------------------------|
| `location-events`      | 32         | 7 days        | `device_id`   | Raw inbound location events          |
| `geofence-events`      | 16         | 24 hours      | `device_id`   | Events for geofence detection        |
| `analytics-events`     | 16         | 24 hours      | H3 cell ID    | Events for spatial aggregation       |
| `replay-events`        | 4          | 7 days        | `job_id`      | Replay job control messages          |
| `dead-letter-events`   | 8          | 30 days       | `source_topic`| Failed events with error context     |
| `ws-notifications`     | 16         | 1 hour        | `tenant_id`   | WebSocket push payloads              |

**Partitioning strategy:** `location-events` is partitioned by `device_id` hash. This guarantees that all events from a single device land on the same partition, enabling per-device ordering without global coordination.

**Limitation:** Hot devices (e.g., one device generating 10x average load) can create partition imbalance. Mitigated by choosing 32 partitions to distribute probability and monitoring per-partition consumer lag. If device concentration becomes severe, sub-partitioning by `(device_id, shard)` is the next step.

---

## Database Ownership

| Table Group                   | Owner / Writer                    |
|-------------------------------|-----------------------------------|
| `tenants`, `users`            | API Gateway                       |
| `devices`                     | API Gateway                       |
| `location_events`             | Geospatial Processing Worker      |
| `latest_device_locations`     | Geospatial Processing Worker      |
| `geofences`                   | API Gateway                       |
| `device_geofence_state`       | Geofence Processing Worker        |
| `geofence_transition_events`  | Geofence Processing Worker        |
| `spatial_aggregations`        | Analytics Aggregation Worker      |
| `processing_windows`          | Analytics Aggregation Worker      |
| `replay_jobs`                 | Replay Worker + API Gateway       |
| `audit_logs`                  | All services (append-only)        |

**Rule:** No service writes to tables it does not own. All cross-service reads are SELECT-only.

---

## Consistency Guarantees

| Operation                        | Guarantee                                     |
|----------------------------------|-----------------------------------------------|
| Event acceptance (POST /events)  | At-least-once delivery to Kafka               |
| Latest location update           | Last-write-wins by event_timestamp            |
| Geofence transition              | Exactly-once DB write via idempotent upsert   |
| Analytics window                 | At-least-once aggregation; dedup by event_id  |
| Replay output                    | Isolated; does not affect live analytics      |

GeoStream does **not** claim global exactly-once processing. It achieves exactly-once **outcomes** through idempotent DB operations guarded by unique constraints, with at-least-once Kafka delivery.

---

## Scaling Strategy

| Component           | Scale-out mechanism                                   |
|---------------------|-------------------------------------------------------|
| API Gateway         | Horizontal replicas behind Nginx (stateless)          |
| Geospatial Worker   | Add consumer group members; Kafka rebalances          |
| Geofence Worker     | Add consumer group members                            |
| Analytics Worker    | Add consumer group members                            |
| PostgreSQL          | Read replicas for analytics queries; PgBouncer pooler |
| Redis               | Redis Cluster for session/cache sharding              |
| WebSocket           | Redis pub/sub required for multi-node fanout          |
