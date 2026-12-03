# GeoStream Data Flow

## Event Ingestion Flow (Happy Path)

```mermaid
sequenceDiagram
    participant D as Device / Client
    participant N as Nginx
    participant A as API Gateway
    participant K as Kafka
    participant GW as Geospatial Worker
    participant GF as Geofence Worker
    participant AW as Analytics Worker
    participant PG as PostgreSQL/PostGIS
    participant R as Redis
    participant WS as WebSocket Client

    D->>N: POST /v1/events/batch (JWT)
    N->>A: Proxy request
    A->>A: Authenticate JWT, extract tenant_id
    A->>A: Validate Pydantic schema (all events)
    A->>A: Check per-event dedup (Redis bloom filter, short-lived)
    A->>K: Produce messages to location-events (device_id key)
    K-->>A: Ack (all replicas confirmed)
    A-->>D: 202 Accepted {batch_id, accepted_count}

    Note over K,GW: Asynchronous processing begins

    GW->>K: Poll location-events
    GW->>GW: Deserialize + validate event
    GW->>PG: INSERT INTO location_events (ON CONFLICT DO NOTHING on event_id)
    GW->>PG: UPSERT latest_device_locations (WHERE event_timestamp > current)
    GW->>K: Produce to geofence-events (device_id key)
    GW->>K: Produce to analytics-events (H3 cell key)
    GW->>K: Commit offset (after DB commit)

    GF->>K: Poll geofence-events
    GF->>PG: SELECT active geofences for tenant (Redis cache, TTL 30s; invalidated on geofence create/update/delete)
    GF->>GF: ST_Contains(geofence_geom, event_point) for each geofence
    Note over GF,PG: BEGIN TRANSACTION
    GF->>PG: SELECT device_geofence_state WHERE device_id=? AND geofence_id=? FOR UPDATE (row lock)
    GF->>PG: If state changed: INSERT geofence_transition_events (unique: device_id, geofence_id, triggering_event_id)
    GF->>PG: UPDATE device_geofence_state SET is_inside=?, last_transition_at=?, last_event_id=?
    Note over GF,PG: COMMIT TRANSACTION
    GF->>K: Produce to ws-notifications (tenant_id key)
    GF->>K: Commit offset (after transaction commit)

    AW->>K: Poll analytics-events
    AW->>AW: Determine H3 cell, time window
    AW->>PG: UPSERT spatial_aggregations (increment counters)
    AW->>R: Update hot-cell cache
    AW->>K: Commit offset

    A->>K: Poll ws-notifications (WebSocket delivery consumer)
    A->>A: Filter by active subscriptions
    A->>WS: Push relevant notifications
```

---

## Trajectory Query Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Gateway
    participant PG as PostgreSQL

    C->>A: GET /v1/devices/{id}/trajectory?start=...&end=...&cursor=...
    A->>A: Validate device ownership (device.tenant_id == current_tenant_id)
    A->>PG: SELECT from location_events WHERE device_id=? AND event_timestamp BETWEEN ? AND ? ORDER BY event_timestamp LIMIT 101 cursor-condition
    PG-->>A: Rows + has_more indicator
    A-->>C: 200 { data: [...], pagination: { cursor, has_more } }
```

---

## Geofence Event Query Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Gateway
    participant R as Redis
    participant PG as PostgreSQL

    C->>A: GET /v1/geofences/{id}/events?start=...
    A->>A: Validate geofence ownership
    A->>R: Check cache for recent geofence events
    alt Cache hit
        R-->>A: Cached data
    else Cache miss
        A->>PG: SELECT from geofence_transition_events WHERE geofence_id=? AND event_timestamp >= ?
        PG-->>A: Rows
        A->>R: Cache results (TTL 30s)
    end
    A-->>C: 200 { data: [...], pagination: ... }
```

---

## Heatmap Analytics Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Gateway
    participant R as Redis
    participant PG as PostgreSQL

    C->>A: GET /v1/analytics/heatmap?resolution=7&start=...&end=...
    A->>A: Validate query bounds (max 7 days, resolution 5-9)
    A->>R: Check heatmap cache for exact (tenant, resolution, window) key
    alt Cache hit (TTL 60s for recent data)
        R-->>A: Cached H3 cells + counts
    else Cache miss
        A->>PG: SELECT h3_cell_id, SUM(event_count), AVG(avg_speed) FROM spatial_aggregations WHERE tenant_id=? AND h3_resolution=? AND window_start >= ? AND window_end <= ? GROUP BY h3_cell_id
        PG-->>A: Aggregated rows (database-side aggregation, NOT loading all events)
        A->>R: Cache result (TTL based on data recency)
    end
    A-->>C: 200 { cells: [{h3_id, count, avg_speed}], resolution: 7 }
```

---

## Replay Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API Gateway
    participant PG as PostgreSQL
    participant K as Kafka
    participant RW as Replay Worker

    C->>A: POST /v1/streams/{stream_id}/replay { source_start, source_end }
    A->>PG: INSERT replay_jobs (status=PENDING, idempotent on duplicate job)
    A->>K: Produce to replay-events { job_id, source_start, source_end }
    A-->>C: 202 { job_id, status: "PENDING" }

    RW->>K: Poll replay-events
    RW->>PG: UPDATE replay_jobs SET status=RUNNING
    RW->>PG: Paginated SELECT from location_events WHERE tenant_id=? AND event_timestamp BETWEEN ? AND ? ORDER BY event_timestamp (from last_checkpoint_event_id if resuming)

    loop Process each page
        RW->>RW: Apply geospatial + analytics processing to replay namespace
        RW->>PG: INSERT into replay_spatial_aggregations (scoped by job_id)
        RW->>PG: UPDATE replay_jobs SET last_checkpoint_event_id=?, events_processed=?
    end

    RW->>PG: UPDATE replay_jobs SET status=COMPLETED
    C->>A: GET /v1/streams/{stream_id}/status
    A->>PG: SELECT replay_jobs WHERE id=?
    A-->>C: 200 { status: "COMPLETED", events_processed: N }
```

---

## WebSocket Live Update Flow

```mermaid
sequenceDiagram
    participant C as WS Client
    participant A as API / WS Handler
    participant R as Redis
    participant K as Kafka

    C->>A: WS Upgrade + JWT in first WebSocket message (PREFERRED) OR query param (DISCOURAGED: query params appear in Nginx/proxy access logs, exposing the token)
    A->>A: Validate JWT, extract tenant_id
    A->>R: Store subscription { conn_id, tenant_id, subscribed_devices, subscribed_geofences }
    A-->>C: { type: "connected", conn_id }

    C->>A: { type: "subscribe", device_ids: [...] }
    A->>A: Validate devices belong to tenant
    A->>R: Update subscription filter

    Note over K,A: Background consumer delivers notifications

    K->>A: ws-notifications message { tenant_id, device_id, event_type, payload }
    A->>A: Look up connections subscribed to this device (from in-memory map or Redis)
    A->>A: Check outbound queue length (backpressure)
    alt Queue not full
        A->>C: Send JSON message
    else Queue full (slow client)
        A->>A: Drop message, increment slow_client_drops counter
        A->>C: { type: "overflow", dropped_count: N }
    end

    C->>A: Ping frame every 30s
    A-->>C: Pong frame
    Note over A: If no ping within 90s, close connection and clean up subscription
```

---

## Late Event Handling Flow

```mermaid
flowchart TD
    E[Event arrives at Geospatial Worker] --> TS[Extract event_timestamp]
    TS --> WM{Is event_timestamp >= current watermark - allowed_lateness?}
    WM -->|Yes| PROC[Process normally\nUpdate location if newer\nSend to analytics]
    WM -->|No, but within extended tolerance| LATE[Mark as LATE\nRecord in location_events\nDo NOT update latest_device_location\nSend to late_analytics correction queue]
    WM -->|Beyond extended tolerance| DROP[Mark as TOO_LATE\nInsert into dead_letter_events with reason\nEmit metric late_event_beyond_tolerance]
    LATE --> CORR[Analytics worker applies\ncorrection to finalized window\nif window revision policy allows]
```

---

## Deduplication Flow

```mermaid
flowchart TD
    E[Event received by Geospatial Worker] --> RC[Check Redis cache\nBloom filter on event_id\nTTL: 1 hour]
    RC -->|Not in cache| DB[Attempt INSERT INTO location_events\nON CONFLICT ON event_id DO NOTHING]
    RC -->|Likely duplicate| SKIP[Skip event\nReturn DUPLICATE status\nEmit duplicate_event metric]
    DB -->|rows_affected = 1| OK[Event is new\nContinue processing]
    DB -->|rows_affected = 0| SKIP2[Duplicate detected at DB level\nSkip downstream\nEmit duplicate_event metric]
    OK --> CACHE[Add event_id to Redis bloom filter]
```

**Why two levels of dedup?**
- Redis bloom filter: fast, eliminates most duplicates without DB round-trip.
- PostgreSQL unique constraint: durable truth; correct across worker restarts and Redis flushes.
- Redis is NOT sufficient alone: a Redis flush or restart would lose dedup history and allow duplicates to re-enter.

---

## Geofence Transition Atomicity

The geofence state transition is a critical read-modify-write operation. It MUST execute inside a single database transaction using `SELECT ... FOR UPDATE` to prevent:

1. **Crash between INSERT and UPDATE:** Worker crashes after recording the transition but before updating the state table. On redelivery, INSERT hits the unique constraint (correctly skipped), and UPDATE runs — bringing the state table to the correct value. Without the transaction, the state table remains stale permanently.

2. **Concurrent reader during rebalance:** Two workers briefly assigned to the same events (possible during Kafka consumer group rebalance) could both read `is_inside=false` and both attempt to record an entry transition. `SELECT FOR UPDATE` serializes this — the second transaction waits for the first to commit, then reads the updated state and skips the transition.

**Transaction boundary:**
```python
async with db.begin():  # single atomic transaction
    state = await db.execute(
        select(DeviceGeofenceState)
        .where(DeviceGeofenceState.device_id == device_id,
               DeviceGeofenceState.geofence_id == geofence_id)
        .with_for_update()  # row-level lock
    )
    if state_changed(state, is_now_inside):
        db.add(GeofenceTransitionEvent(...))   # INSERT
        state.is_inside = is_now_inside        # UPDATE
        state.last_event_id = event_id
        state.last_transition_at = event_timestamp
# COMMIT here — Kafka offset committed AFTER this succeeds
```
