# GeoStream Failure Model

This document is the failure matrix for GeoStream. For every scenario it documents: trigger, expected behavior, consistency guarantee, retry behavior, recovery mechanism, alert, and test reference.

---

## Event Ingestion Failures

### F-ING-001: Invalid event in batch

| Field | Detail |
|---|---|
| Trigger | Event fails Pydantic validation (bad coordinates, missing field, future timestamp > 10s) |
| Expected behavior | Batch processes remaining valid events; invalid events returned in `rejected` list with per-event reason |
| Consistency guarantee | No partial writes for invalid events |
| Retry behavior | No retry; client must fix the event |
| Recovery mechanism | Client-side: fix and resubmit |
| Alert | None (expected; metric: `events_rejected_total`) |
| Test | `tests/unit/test_event_validation.py::test_invalid_coordinates` |

### F-ING-002: Duplicate event in batch

| Field | Detail |
|---|---|
| Trigger | `event_id` already present in `location_events` or Redis bloom filter |
| Expected behavior | Event counted as `duplicate` in batch response; not reprocessed |
| Consistency guarantee | No double-counting in analytics; no duplicate geofence transitions |
| Retry behavior | No retry; idempotent at PostgreSQL unique constraint |
| Recovery mechanism | None required |
| Alert | Metric: `duplicate_events_total`; alert if rate exceeds 5% of accepted events |
| Test | `tests/integration/test_event_ingestion.py::test_duplicate_event` |

### F-ING-003: Kafka unavailable during ingestion

| Field | Detail |
|---|---|
| Trigger | Kafka broker unreachable; producer timeout |
| Expected behavior | API returns `HTTP 503 Service Unavailable` with `Retry-After: 5` header |
| Consistency guarantee | No events are reported as accepted that were not persisted to Kafka |
| Retry behavior | Producer retries internally for `delivery.timeout.ms=30000` before failing the call |
| Recovery mechanism | Client retries with same `event_id` values when Kafka recovers |
| Alert | `kafka_producer_errors_total > 0` for 30s |
| Test | `tests/failure/test_kafka_unavailable.py::test_ingestion_kafka_down` |

### F-ING-004: Oversized batch

| Field | Detail |
|---|---|
| Trigger | Batch contains > 1,000 events (configurable) |
| Expected behavior | HTTP 400 `BATCH_TOO_LARGE` before any processing |
| Consistency guarantee | No partial processing |
| Retry behavior | Client must split batch |
| Recovery mechanism | None |
| Alert | Metric: `oversized_batch_rejections_total` |
| Test | `tests/unit/test_batch_validation.py::test_batch_size_limit` |

### F-ING-005: Database unavailable during write

| Field | Detail |
|---|---|
| Trigger | PostgreSQL unreachable when worker attempts `location_events` insert |
| Expected behavior | Worker does not commit Kafka offset; Kafka redelivers event |
| Consistency guarantee | At-least-once; event will be processed when DB recovers |
| Retry behavior | Worker retries DB connection with exponential backoff (1s, 2s, 4s, 8s, up to 60s) |
| Recovery mechanism | Automatic on DB recovery |
| Alert | `db_connection_errors_total > 0` for 15s |
| Test | `tests/failure/test_db_unavailable.py::test_worker_db_outage` |

---

## Kafka Failures

### F-KAF-001: Consumer crash during processing

| Field | Detail |
|---|---|
| Trigger | Worker process killed (SIGKILL) while processing a message |
| Expected behavior | Kafka session timeout detected; partition reassigned to another consumer; event redelivered |
| Consistency guarantee | At-least-once; `ON CONFLICT DO NOTHING` on `event_id` prevents double-write |
| Retry behavior | Automatic via Kafka consumer group rebalance |
| Recovery mechanism | New consumer continues from last committed offset |
| Alert | Consumer group member departure metric |
| Test | `tests/failure/test_worker_crash.py::test_crash_during_processing` |

### F-KAF-002: Poison message (deserialization failure)

| Field | Detail |
|---|---|
| Trigger | Message in Kafka cannot be deserialized (corrupt bytes, schema mismatch) |
| Expected behavior | After max_retries (3), message sent to `dead-letter-events`; offset committed; processing continues |
| Consistency guarantee | Main pipeline unblocked; original bytes preserved in dead-letter |
| Retry behavior | 3 retries with 1s delay; on exhaustion → dead-letter |
| Recovery mechanism | Manual investigation via dead-letter monitor; original bytes preserved for replay |
| Alert | `dead_letter_messages_total` rate > 0 for 60s |
| Test | `tests/failure/test_poison_message.py::test_corrupt_message_dead_letter` |

### F-KAF-003: Consumer rebalance

| Field | Detail |
|---|---|
| Trigger | Consumer group member joins or leaves; partition reassignment occurs |
| Expected behavior | In-flight message processing completes or is rolled back; no duplicate commits |
| Consistency guarantee | No data loss; possible duplicate processing caught by DB unique constraint |
| Retry behavior | Automatic |
| Recovery mechanism | Kafka `on_revoke` callback: stop processing current batch before revocation completes |
| Alert | `consumer_rebalance_total` metric; alert if rebalances > 5/minute |
| Test | `tests/concurrency/test_consumer_rebalance.py` |

---

## Geospatial Processing Failures

### F-GEO-001: Invalid polygon on creation

| Field | Detail |
|---|---|
| Trigger | POST /v1/geofences with self-intersecting, too-large, or coordinate-out-of-range polygon |
| Expected behavior | HTTP 422 `INVALID_GEOMETRY` with specific violation details |
| Consistency guarantee | No partial write |
| Retry behavior | None; client must fix geometry |
| Recovery mechanism | None |
| Alert | None |
| Test | `tests/unit/test_geometry_validation.py` |

### F-GEO-002: Out-of-order geofence event

| Field | Detail |
|---|---|
| Trigger | Event for device at T=10 arrives after event at T=15 has been processed |
| Expected behavior | Event at T=10 does not override the T=15 state in `latest_device_locations`. Geofence detection compares T=10 event against `device_geofence_state.last_transition_at`; if T=10 < last_transition_at, no new transition is generated |
| Consistency guarantee | Latest-state correctness preserved |
| Retry behavior | None required |
| Recovery mechanism | None required; handled by timestamp guards |
| Alert | Metric: `out_of_order_events_total` |
| Test | `tests/unit/test_event_ordering.py::test_out_of_order_no_state_regression` |

### F-GEO-003: Worker restart during geofence transition

| Field | Detail |
|---|---|
| Trigger | Worker killed after partial work inside geofence transition; Kafka offset not committed |
| Expected behavior | Full INSERT + UPDATE runs inside a single DB transaction with `SELECT FOR UPDATE`. On crash: (a) if the transaction committed before crash → Kafka redelivery → INSERT hits unique constraint (skipped) → UPDATE is a no-op because state already correct; (b) if transaction did NOT commit before crash → DB rolls back automatically → Kafka redelivery → full transaction runs cleanly |
| Consistency guarantee | Exactly-once transition record AND exactly-once state update. The transaction boundary prevents the state table from becoming permanently out-of-sync with the transition log. |
| Retry behavior | Automatic via Kafka redelivery |
| Recovery mechanism | Atomic transaction (`SELECT FOR UPDATE` + INSERT + UPDATE in one `BEGIN/COMMIT`). **Without this transaction, a crash between INSERT and UPDATE permanently corrupts `device_geofence_state` — the transition is recorded but the state remains at the pre-transition value, causing every subsequent event to generate a spurious duplicate transition.** |
| Alert | None; handled automatically by transaction semantics |
| Test | `tests/failure/test_geofence_idempotency.py::test_restart_during_transition` and `::test_state_table_consistent_after_crash` |

---

## Database Failures

### F-DB-001: Connection pool exhaustion

| Field | Detail |
|---|---|
| Trigger | All DB connections in pool are in use; new request cannot acquire connection |
| Expected behavior | Request waits up to `pool_timeout` (5s); if not acquired, returns HTTP 503 |
| Consistency guarantee | No partial operation |
| Retry behavior | Caller-side retry with backoff |
| Recovery mechanism | Automatic as connections are released |
| Alert | `db_pool_exhaustion_total > 0` for 10s |
| Test | `tests/concurrency/test_db_pool_exhaustion.py` |

### F-DB-002: Deadlock

| Field | Detail |
|---|---|
| Trigger | Two transactions acquire conflicting row locks |
| Expected behavior | PostgreSQL detects deadlock; rolls back one transaction; application retries |
| Consistency guarantee | No data corruption; one transaction succeeds |
| Retry behavior | Automatic retry (up to 3) with 100ms jitter |
| Recovery mechanism | Deadlock victim is retried |
| Alert | `db_deadlock_total > 0` rate metric |
| Test | `tests/concurrency/test_concurrent_geofence_update.py` |

### F-DB-003: Migration failure

| Field | Detail |
|---|---|
| Trigger | Alembic migration script fails (bad SQL, constraint violation on existing data) |
| Expected behavior | Migration container exits non-zero; API and worker containers do not start |
| Consistency guarantee | Schema remains at previous version |
| Retry behavior | None automatic; operator must fix and redeploy |
| Recovery mechanism | Fix migration script, redeploy |
| Alert | Deployment pipeline alert (non-zero exit code) |
| Test | `tests/integration/test_migrations.py::test_migration_failure_rollback` |

---

## Redis Failures

### F-RED-001: Redis unavailable

| Field | Detail |
|---|---|
| Trigger | Redis unreachable (network partition or crash) |
| Expected behavior | Bloom filter dedup bypassed (falls back to DB-only dedup); WebSocket subscriptions lost (clients reconnect); cache misses served from DB; rate limiting temporarily relaxed |
| Consistency guarantee | Correctness maintained via DB unique constraints; some performance degradation |
| Retry behavior | Redis client reconnects automatically with backoff |
| Recovery mechanism | Automatic on Redis recovery; subscription state rebuilt from reconnecting clients |
| Alert | `redis_connection_errors_total > 0` for 15s |
| Test | `tests/failure/test_redis_unavailable.py` |

### F-RED-002: Cache stampede

| Field | Detail |
|---|---|
| Trigger | A popular cache key expires; many concurrent requests hit DB simultaneously |
| Expected behavior | Probabilistic early expiration (PER algorithm) prevents simultaneous expiry; or single-flight lock prevents multiple DB fetches |
| Consistency guarantee | DB always has authoritative data |
| Retry behavior | Competing requests wait for lock holder |
| Recovery mechanism | Lock-based single-flight using Redis `SET NX EX` |
| Alert | `db_query_latency_p99` spike metric |
| Test | `tests/concurrency/test_cache_stampede.py` |

---

## Worker Failures

### F-WRK-001: Multiple workers processing same partition

| Field | Detail |
|---|---|
| Trigger | Cannot happen with proper Kafka consumer group: Kafka guarantees each partition is assigned to at most one consumer per group |
| Expected behavior | N/A — prevented by Kafka design |
| Consistency guarantee | N/A |
| Retry behavior | N/A |
| Recovery mechanism | N/A |
| Alert | N/A |
| Test | Documented as guaranteed by Kafka |

### F-WRK-002: Replay worker interruption

| Field | Detail |
|---|---|
| Trigger | Replay worker process killed mid-replay |
| Expected behavior | Replay job remains in `RUNNING` state; stuck-job detector moves it to `INTERRUPTED` after `stuck_job_timeout` (5 minutes); client can re-trigger replay |
| Consistency guarantee | Replay output is idempotent (scoped by job_id); re-run appends from last checkpoint |
| Retry behavior | Automatic from `last_checkpoint_event_id` |
| Recovery mechanism | Checkpoint persisted in `replay_jobs` table every 100 events |
| Alert | `replay_job_stuck_total` metric |
| Test | `tests/failure/test_replay_interruption.py` |

---

## WebSocket Failures

### F-WS-001: Slow client

| Field | Detail |
|---|---|
| Trigger | Client's TCP receive window fills; writes block |
| Expected behavior | Outbound queue fills to cap (500 msgs); new messages are dropped; client receives `{"type":"overflow","dropped":N}` message; connection is not terminated |
| Consistency guarantee | Live updates are best-effort; no historical data lost |
| Retry behavior | None; real-time delivery is not guaranteed |
| Recovery mechanism | Client should subscribe to replay for missing updates |
| Alert | `ws_slow_client_drops_total` metric |
| Test | `tests/failure/test_ws_slow_client.py` |

### F-WS-002: Authentication expiry during session

| Field | Detail |
|---|---|
| Trigger | JWT expires while WebSocket session is active |
| Expected behavior | Server sends `{"type":"auth_expired"}` message; closes connection with code 4001 |
| Consistency guarantee | No data delivered after token expiry |
| Retry behavior | Client must reconnect with fresh token |
| Recovery mechanism | Client-side reconnect logic |
| Alert | Metric: `ws_auth_expired_total` |
| Test | `tests/integration/test_ws_auth_expiry.py` |

---

## Deployment Failures

### F-DEP-001: Bad image deployment (application crash loop)

| Field | Detail |
|---|---|
| Trigger | New image has startup error; container exits immediately |
| Expected behavior | Docker health check fails; container enters restart policy; Nginx returns 502 |
| Consistency guarantee | No data loss; previous version's DB state is intact |
| Retry behavior | Docker restart policy (max 3 retries) |
| Recovery mechanism | Rollback: `docker compose up --scale api=0 && docker compose up -d --no-deps api` with previous image tag |
| Alert | Container restart count metric from Docker/Prometheus |
| Test | Deployment runbook verification test |

### F-DEP-002: Failed migration on deployment

| Field | Detail |
|---|---|
| Trigger | `alembic upgrade head` exits non-zero in migration container |
| Expected behavior | Migration container exits; `depends_on: migration: condition: service_completed_successfully` prevents API and workers from starting |
| Consistency guarantee | Schema unchanged; services offline |
| Retry behavior | None automatic |
| Recovery mechanism | Fix migration, rebuild, redeploy |
| Alert | Pipeline alert on non-zero exit |
| Test | `tests/integration/test_migrations.py::test_startup_blocked_on_migration_failure` |
