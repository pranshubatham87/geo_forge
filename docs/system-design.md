# GeoStream System Design

## Technology Stack Justification

| Component        | Technology          | Version  | Justification                                                                     |
|------------------|---------------------|----------|-----------------------------------------------------------------------------------|
| Backend          | Python + FastAPI    | 3.12 / 0.115 | Async-native, Pydantic 2 integration, OpenAPI auto-generation                |
| Database         | PostgreSQL          | 16       | ACID, row-level locking, strong PostGIS support                                   |
| Spatial DB       | PostGIS             | 3.4      | ST_Contains, ST_DWithin, GiST indexing, standard for production spatial work      |
| Event streaming  | Apache Kafka        | 3.7 (KRaft) | Durable log, partition-based ordering, consumer group rebalancing             |
| Cache            | Redis               | 7.2      | TTL support, Pub/Sub, sorted sets for rate limiting                               |
| Spatial indexing | H3 (Uber)           | 4.1      | Hexagonal tiling for density aggregation, predictable area, neighbor traversal    |
| ORM              | SQLAlchemy          | 2.x      | Async support (asyncpg), type-safe expressions, Alembic integration               |
| Migrations       | Alembic             | 1.13     | Only schema authority; no raw DDL permitted outside migrations                    |
| Validation       | Pydantic            | 2.x      | Native FastAPI integration, field validators, model serialization                 |
| DB Driver        | asyncpg             | 0.29     | High-performance async PostgreSQL driver                                          |
| Monitoring       | Prometheus          | 2.52     | Pull-based metrics, well-supported Python client                                  |
| Dashboards       | Grafana             | 10.4     | Prometheus datasource, alert rules, geospatial panels                             |
| Tracing          | OpenTelemetry       | 1.24     | Vendor-neutral; OTLP export; Kafka context propagation                            |
| Containers       | Docker              | 26       | Multi-stage builds, non-root users                                                |
| Reverse Proxy    | Nginx               | 1.25     | TLS termination, security headers, proxy buffering                                |
| CI/CD            | GitHub Actions      | —        | Native to GitHub; matrix builds for multi-service test isolation                  |
| Testing          | Pytest + HTTPX      | 8.x / 0.27 | Async test support, real HTTP client for integration tests                      |

---

## Entity Relationship Diagram

```mermaid
erDiagram
    TENANTS {
        uuid id PK
        string name
        string slug UK
        bool is_active
        timestamp created_at
    }

    USERS {
        uuid id PK
        uuid tenant_id FK
        string email UK
        string hashed_password
        string role
        bool is_active
        timestamp created_at
        timestamp last_login
    }

    DEVICES {
        uuid id PK
        uuid tenant_id FK
        uuid registered_by FK
        string device_name
        string device_type
        jsonb metadata
        string status
        timestamp created_at
        timestamp updated_at
    }

    LOCATION_EVENTS {
        uuid id PK
        uuid event_id UK
        uuid device_id FK
        uuid tenant_id FK
        geometry point_geom
        float latitude
        float longitude
        float speed
        float heading
        timestamp event_timestamp
        timestamp ingested_at
        timestamp processed_at
        string processing_state
        string kafka_partition
        bigint kafka_offset
    }

    LATEST_DEVICE_LOCATIONS {
        uuid device_id PK FK
        uuid tenant_id FK
        geometry point_geom
        float latitude
        float longitude
        float speed
        float heading
        uuid latest_event_id FK
        timestamp event_timestamp
        timestamp updated_at
    }

    GEOFENCES {
        uuid id PK
        uuid tenant_id FK
        uuid created_by FK
        string name
        geometry polygon_geom
        int vertex_count
        float area_sq_meters
        bool is_active
        timestamp created_at
        timestamp updated_at
    }

    DEVICE_GEOFENCE_STATE {
        uuid device_id FK
        uuid geofence_id FK
        bool is_inside
        uuid last_event_id FK
        timestamp last_transition_at
        timestamp updated_at
    }

    GEOFENCE_TRANSITION_EVENTS {
        uuid id PK
        uuid device_id FK
        uuid geofence_id FK
        uuid tenant_id FK
        string transition_type
        geometry position_geom
        uuid triggering_event_id FK
        timestamp event_timestamp
        timestamp detected_at
    }

    SPATIAL_AGGREGATIONS {
        uuid id PK
        uuid tenant_id FK
        string h3_cell_id
        int h3_resolution
        timestamp window_start
        timestamp window_end
        int device_count
        int event_count
        float avg_speed
        timestamp computed_at
        bool is_finalized
    }

    PROCESSING_WINDOWS {
        uuid id PK
        uuid tenant_id FK
        string window_type
        timestamp window_start
        timestamp window_end
        string status
        timestamp watermark_time
        int late_event_count
        timestamp created_at
        timestamp finalized_at
    }

    REPLAY_JOBS {
        uuid id PK
        uuid tenant_id FK
        uuid created_by FK
        timestamp source_start
        timestamp source_end
        string status
        int events_processed
        int events_total
        string error_message
        timestamp created_at
        timestamp started_at
        timestamp completed_at
        timestamp last_checkpoint_at
        uuid last_checkpoint_event_id FK
    }

    AUDIT_LOGS {
        uuid id PK
        uuid tenant_id FK
        uuid user_id FK
        string action
        string resource_type
        uuid resource_id
        jsonb before_state
        jsonb after_state
        string ip_address
        timestamp created_at
    }

    REPLAY_SPATIAL_AGGREGATIONS {
        uuid id PK
        uuid job_id FK
        uuid tenant_id FK
        string h3_cell_id
        int h3_resolution
        timestamp window_start
        timestamp window_end
        int device_count
        int event_count
        float avg_speed
        timestamp computed_at
    }

    TENANTS ||--o{ USERS : "has"
    TENANTS ||--o{ DEVICES : "owns"
    TENANTS ||--o{ GEOFENCES : "owns"
    USERS ||--o{ DEVICES : "registers"
    DEVICES ||--o{ LOCATION_EVENTS : "produces"
    DEVICES ||--|| LATEST_DEVICE_LOCATIONS : "has one"
    DEVICES ||--o{ DEVICE_GEOFENCE_STATE : "tracked in"
    GEOFENCES ||--o{ DEVICE_GEOFENCE_STATE : "tracks"
    DEVICES ||--o{ GEOFENCE_TRANSITION_EVENTS : "generates"
    GEOFENCES ||--o{ GEOFENCE_TRANSITION_EVENTS : "generates"
    REPLAY_JOBS ||--o{ REPLAY_SPATIAL_AGGREGATIONS : "produces"
```

**Note on `REPLAY_SPATIAL_AGGREGATIONS`:** Scoped entirely by `job_id`. Never merged into `spatial_aggregations`. Retained for `replay_job_retention_days` (default 30) after job completion, then purged. This ensures replay output is inspectable but does not accumulate indefinitely.

---

## API Contract Summary

All APIs are under `/v1/` prefix. All responses include `X-Request-Id` header.

### Standard Error Response

```json
{
  "error": {
    "code": "ERROR_CODE_SNAKE_UPPER",
    "message": "Human-readable description",
    "request_id": "uuid",
    "details": {}
  }
}
```

### Authentication

All APIs (except `/health/*`) require a valid JWT Bearer token in the `Authorization` header. JWT tokens include `tenant_id`, `user_id`, and `role` claims.

### API Contracts

| # | Method | Path                               | Auth Required | Description                            |
|---|--------|------------------------------------|---------------|----------------------------------------|
| 1 | POST   | /v1/devices                        | Yes           | Register device                        |
| 2 | GET    | /v1/devices/{device_id}/location   | Yes           | Latest device location                 |
| 3 | GET    | /v1/devices/{device_id}/trajectory | Yes           | Historical trajectory with pagination  |
| 4 | POST   | /v1/events/batch                   | Yes           | Batch event ingestion                  |
| 5 | POST   | /v1/geofences                      | Yes           | Create polygon geofence                |
| 6 | GET    | /v1/geofences                      | Yes           | List tenant geofences (paginated)      |
| 7 | GET    | /v1/geofences/{id}/events          | Yes           | Geofence entry/exit history            |
| 8 | GET    | /v1/analytics/heatmap              | Yes           | H3 hex density data                    |
| 9 | GET    | /v1/analytics/traffic              | Yes           | Regional movement stats                |
| 10| GET    | /v1/analytics/processing-lag       | Yes           | Event-time vs processing-time stats    |
| 11| POST   | /v1/streams/{stream_id}/replay     | Yes           | Request historical replay              |
| 12| GET    | /v1/streams/{stream_id}/status     | Yes           | Stream and replay status               |

**`stream_id` definition:** A `stream_id` is a stable tenant-scoped identifier for a logical processing stream. In Phase 0, GeoStream supports one stream per tenant, whose `stream_id` equals `"default"` (a reserved name). Future phases may support named streams. The `POST /v1/streams/{stream_id}/replay` endpoint creates a replay `job_id` scoped to that stream. The `GET /v1/streams/{stream_id}/status` returns both live-processing status (consumer lag, throughput) and the status of the most recent replay job for that stream. Valid values for `stream_id`: `"default"` only in the initial implementation. Supplying any other value returns HTTP 404 `STREAM_NOT_FOUND`.
| 13| WS     | /v1/ws/live                        | Yes           | Live geospatial updates                |
| 14| GET    | /health/live                       | No            | Liveness probe                         |
| 15| GET    | /health/ready                      | No            | Readiness probe                        |

---

## Pagination Design

All list endpoints use **cursor-based pagination** (not offset). Cursor is a base64-encoded string carrying the last row's sort key. Rationale: offset pagination degrades at high offsets on large tables; cursor pagination is O(1) regardless of position.

```json
{
  "data": [...],
  "pagination": {
    "cursor": "base64string",
    "has_more": true,
    "limit": 100
  }
}
```

---

## Authentication Design Decision

**Choice:** JWT (HS256) with short-lived access tokens (15 minutes) and refresh tokens (7 days) with rotation.

**Rationale:**
- Devices need to authenticate without user interaction; API key → JWT exchange is the cleanest pattern.
- Short access token lifetime limits blast radius of token theft.
- Refresh token rotation means a stolen refresh token can be detected (invalidation triggers on second use).

**Tenant isolation is enforced at every query level:** every database query that returns tenant-scoped data includes a `WHERE tenant_id = :current_tenant_id` predicate. This is verified in integration tests.

---

## Rate Limiting Design

Rate limiting is implemented at two levels:

1. **Nginx level:** Global rate limit per IP (100 req/s, burst 200).
2. **Application level:** Per-API-key rate limit for `/v1/events/batch` using Redis sliding window (10,000 events/minute per device group, configurable per tenant).

Requests that exceed limits return `HTTP 429` with `Retry-After` header.
