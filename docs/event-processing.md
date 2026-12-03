# GeoStream Event Processing Design

## Event Lifecycle State Machine

```
RECEIVED          → Event arrives at API
VALIDATED         → Passes schema + semantic validation (coordinates, timestamps, device ownership)
DURABLY_ACCEPTED  → Kafka producer ack received (all ISR replicas confirmed)
PUBLISHED         → Offset committed; event visible to consumers
PROCESSING        → Consumer has polled and started DB operations
PROCESSED         → DB INSERT completed, offset committed
---
REJECTED          → Validation failed (returned to client with reason)
DUPLICATE         → event_id already exists in location_events (idempotent skip)
LATE              → event_timestamp < watermark - allowed_lateness but within tolerance
TOO_LATE          → event_timestamp < watermark - max_lateness (sent to dead-letter)
FAILED            → Processing error after retry exhaustion → dead-letter
```

**State transition rules:**
- An event cannot move from DURABLY_ACCEPTED to REJECTED (validation happens before acceptance).
- DUPLICATE does not cause processing failure; it is an expected normal condition.
- PROCESSED is only recorded after the DB INSERT returns rows_affected = 1 (or 0 for a detected duplicate).
- An event in PROCESSING that causes a worker crash will be redelivered by Kafka to PUBLISHED state; it will re-enter processing and hit the unique constraint, becoming DUPLICATE if already partially written.

---

## Event Identity

Every inbound event must carry a client-supplied `event_id` (UUID v4).

**Why client-supplied?**
- Clients can retry a failed batch submission and use the same `event_id` values.
- The API does not need to track outstanding requests to prevent double-ingestion.
- The unique constraint on `location_events.event_id` is the durable deduplication boundary.

**Requirement on clients:** `event_id` must be stable across retries of the same logical event. If a client generates a new `event_id` for each retry attempt, deduplication will not prevent double-counting. This is documented in the API contract.

---

## Per-Device Event Ordering

### Partition Key
All events are keyed by `device_id` before publishing to Kafka. Within a single Kafka partition, messages are strictly ordered by offset (append order).

### Business Ordering Goal
For each device, the **latest location** must reflect the highest `event_timestamp`, not the highest Kafka offset.

**Problem:** Events from the same device may arrive out of temporal order due to:
- Network jitter between device and API.
- Client-side buffering and batch retry.
- Clock drift on the device.

**Solution: Timestamp-guarded upsert**

```sql
INSERT INTO latest_device_locations (device_id, ..., event_timestamp, ...)
VALUES (:device_id, ..., :event_timestamp, ...)
ON CONFLICT (device_id) DO UPDATE
  SET latitude = EXCLUDED.latitude,
      longitude = EXCLUDED.longitude,
      event_timestamp = EXCLUDED.event_timestamp,
      ...
  WHERE latest_device_locations.event_timestamp < EXCLUDED.event_timestamp;
```

This guarantees that `latest_device_locations` always holds the event with the highest `event_timestamp`, regardless of arrival order.

**Identical timestamps:** If two events share identical `event_timestamp`, the one that wins the upsert is the one that arrives last at the database. This is acceptable: at identical timestamps there is no business-defined ordering, and the final state is deterministic per partition (since device events are partition-local).

**Geofence ordering:** Geofence transition detection uses `event_timestamp` to determine the device's state at any given moment. Out-of-order events are compared against `device_geofence_state.last_transition_at`. An event with an older timestamp than the current state's `last_transition_at` will not trigger a new transition (older event cannot override newer known state).

---

## Event-Time vs Processing-Time

| Timestamp Field     | Description                                      | Source         |
|---------------------|--------------------------------------------------|----------------|
| `event_timestamp`   | When the event occurred on the device            | Device clock   |
| `ingested_at`       | When the API received and accepted the event     | API server UTC |
| `processed_at`      | When the worker completed DB persistence         | Worker UTC     |

**Processing lag** = `processed_at - event_timestamp`

Nominal lag for a healthy system: 500ms–2s.
Alert threshold: lag > 10s sustained for 60s.

---

## Watermark Strategy

GeoStream implements a **per-partition high-watermark** that advances as events are processed.

**Watermark definition:** For each Kafka partition, the watermark is the maximum `event_timestamp` seen across all events processed from that partition, minus a configurable slack.

```
watermark = max(event_timestamp seen on partition P) - allowed_lateness_seconds
```

**Allowed lateness:** Default 60 seconds. Events with `event_timestamp >= watermark` are processed normally.

**Max lateness:** Default 300 seconds (5 minutes). Events with `event_timestamp < (current_processing_time - max_lateness)` are quarantined to dead-letter.

**Window closure:** A time window (e.g., 5-minute aggregation bucket) is considered **candidate for finalization** when the partition watermark advances past `window_end`. It becomes **finalized** after `allowed_lateness` additional time passes. After finalization, late-arriving events matching the window are logged but do not update the finalized aggregate.

**Watermark persistence:** Watermarks are stored per partition in Redis (`watermark:{topic}:{partition}`) with a 24-hour TTL. On worker restart, the watermark is reloaded from Redis. If Redis is unavailable, the worker resets its in-memory watermark to `now() - allowed_lateness`, which may cause brief re-processing of recent events (idempotent).

---

## Consumer Group Design

| Consumer Group ID             | Topic(s) Consumed           | Parallelism    |
|-------------------------------|-----------------------------|----------------|
| `geo-processing-workers`      | `location-events`           | 32 (= partitions) |
| `geofence-processing-workers` | `geofence-events`           | 16             |
| `analytics-workers`           | `analytics-events`          | 16             |
| `replay-workers`              | `replay-events`             | 4              |
| `ws-notification-delivery`    | `ws-notifications`          | 16             |
| `dead-letter-monitor`         | `dead-letter-events`        | 2              |

Each worker process runs one consumer group member. Adding more processes causes Kafka to rebalance partitions automatically.

**Important: `analytics-events` messages are NOT in `event_timestamp` order.**

The geo worker publishes to `analytics-events` keyed by H3 cell, drawing from `location-events` partitioned by `device_id`. Events from many different devices with different `event_timestamp` values land on the same `analytics-events` partition in the order the geo worker published them, NOT in device event-time order. The analytics worker MUST NOT assume arrival order implies temporal order. The watermark strategy (per-partition, based on max `event_timestamp` seen) handles this correctly, but the implementation must explicitly sort or bucket events by `event_timestamp` within each processing cycle rather than relying on message sequence.

---

## Dead-Letter Strategy

A message moves to `dead-letter-events` when:
1. Deserialization fails.
2. Processing raises an unrecoverable exception after `max_retries` (default 3).
3. Event is `TOO_LATE` (beyond max_lateness).
4. Database constraint violations other than the expected deduplication unique constraint.

**Dead-letter message structure:**
```json
{
  "original_topic": "location-events",
  "original_partition": 5,
  "original_offset": 12345,
  "original_key": "device-uuid",
  "failure_reason": "DESERIALIZATION_ERROR | PROCESSING_ERROR | TOO_LATE | ...",
  "error_message": "human-readable error",
  "error_traceback_hash": "sha256 of traceback for grouping (not full traceback)",
  "attempt_count": 3,
  "first_failure_at": "ISO-8601",
  "last_failure_at": "ISO-8601",
  "worker_id": "worker-hostname",
  "original_event_id": "uuid-if-deserializable",
  "original_device_id": "uuid-if-deserializable"
}
```

**Location payload data is NOT included in the dead-letter message body.** The original bytes contain latitude/longitude and must not be stored in the dead-letter topic, which has a 30-day retention and potentially broader access than the main database.

**Investigation of the original event:** The `original_partition` + `original_offset` pair uniquely identifies the original message in `location-events` (which has 7-day retention). An authorized operator can fetch the original bytes directly from Kafka using those coordinates when investigation is needed. This avoids duplicating sensitive location data into a secondary store with weaker access controls.

**When original_offset exceeds retention window:** If investigation is needed after the 7-day window, the original event can be found in the `location_events` PostgreSQL table via `event_id` (if the event was successfully deserialized before the processing error — the `original_event_id` field captures this). If the event failed at deserialization, the bytes are unrecoverable without the original message; this is an accepted limitation documented in the operations runbook.

---

## Backpressure and Flow Control

| Layer              | Mechanism                                                             |
|--------------------|-----------------------------------------------------------------------|
| API → Kafka        | If Kafka `produce()` blocks > `producer_timeout_ms` (5s), return 503 |
| Kafka → Worker     | Kafka consumer `max.poll.records` limits batch size per poll         |
| Worker concurrency | Each worker processes one message at a time per partition            |
| Redis rate limiting| Per-tenant event rate enforced before Kafka publish                  |
| Outbound WS queue  | Per-connection queue capped at 500 messages; overflow drops messages  |

**Consumer lag monitoring:** If `analytics-events` consumer lag exceeds 50,000 messages, an alert fires. If lag exceeds 200,000 messages, the ingestion API returns `HTTP 503` for new batch submissions until lag falls below 100,000.

---

## Kafka Producer Configuration

```python
producer_config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "all",                    # All ISR replicas must ack
    "enable.idempotence": True,       # Idempotent producer (Kafka >= 3.0)
    "retries": 5,
    "retry.backoff.ms": 100,
    "max.in.flight.requests.per.connection": 5,  # Safe with idempotence
    "compression.type": "lz4",
    "batch.size": 65536,              # 64KB
    "linger.ms": 5,                   # Allow small batches to coalesce
    "request.timeout.ms": 10000,
    "delivery.timeout.ms": 30000,
}
```

**`acks=all`** means the event is not considered durably accepted until all in-sync replicas have written it. This is required to honor the "DURABLY_ACCEPTED" semantic in the event lifecycle.

---

## Kafka Consumer Configuration

```python
consumer_config = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": CONSUMER_GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,      # Manual offset commit only
    "max.poll.records": 50,
    "fetch.min.bytes": 1,
    "fetch.max.wait.ms": 500,
    "session.timeout.ms": 30000,
    "heartbeat.interval.ms": 10000,
    "isolation.level": "read_committed",  # Only read committed transactional messages
}
```

**Manual offset commit** is required because we commit only after the DB operation succeeds. Auto-commit would advance the offset regardless of processing outcome, causing data loss on worker crash.
