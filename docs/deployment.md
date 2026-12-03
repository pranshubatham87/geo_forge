# GeoStream Deployment Guide

## Infrastructure Requirements

| Component | Minimum (dev) | Recommended (prod) |
|---|---|---|
| API Gateway (×N) | 1 vCPU, 512MB RAM | 2 vCPU, 2GB RAM, ×3 replicas |
| Geo Worker | 1 vCPU, 512MB RAM | 2 vCPU, 1GB RAM |
| Geofence Worker | 1 vCPU, 512MB RAM | 2 vCPU, 1GB RAM |
| Analytics Worker | 1 vCPU, 512MB RAM | 2 vCPU, 1GB RAM |
| Replay Worker | 1 vCPU, 256MB RAM | 1 vCPU, 512MB RAM |
| PostgreSQL 16 | 2 vCPU, 4GB RAM, 50GB SSD | 4 vCPU, 16GB RAM, 500GB NVMe |
| Kafka (KRaft, 3-node) | 2 vCPU, 4GB RAM each | 4 vCPU, 8GB RAM, 200GB each |
| Redis | 1 vCPU, 1GB RAM | 2 vCPU, 4GB RAM (cluster) |
| Nginx | 1 vCPU, 256MB RAM | 2 vCPU, 512MB RAM |

---

## Required Environment Variables

### API and Workers (shared)

```bash
# Database
DATABASE_URL=postgresql+asyncpg://user:password@postgres:5432/geostream
DATABASE_POOL_SIZE=20
DATABASE_POOL_TIMEOUT=5

# Redis
REDIS_URL=redis://redis:6379/0

# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:9092

# Security
SECRET_KEY=<min 64 chars random hex>
JWT_ALGORITHM=HS256
ACCESS_TOKEN_EXPIRE_MINUTES=15
REFRESH_TOKEN_EXPIRE_DAYS=7

# Application
ENVIRONMENT=production
LOG_LEVEL=INFO
SERVICE_NAME=geostream-api

# Observability
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
PROMETHEUS_PORT=9090

# Rate limiting
MAX_BATCH_SIZE=1000
MAX_EVENTS_PER_MINUTE_PER_TENANT=10000

# Event processing
ALLOWED_LATENESS_SECONDS=60
MAX_LATENESS_SECONDS=300
```

### Secret Generation

```bash
# Generate SECRET_KEY
python -c "import secrets; print(secrets.token_hex(64))"

# Generate database password
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

---

## Docker Compose Files

| File | Purpose |
|---|---|
| `docker-compose.yml` | Base service definitions (images, networks, volumes) |
| `docker-compose.override.yml` | Development overrides (port exposure, hot reload, dev tools) |
| `docker-compose.prod.yml` | Production overrides (resource limits, no exposed infra ports, restart policies) |

### Development startup

```bash
cp .env.example .env
# Edit .env with development values
docker compose up -d
docker compose logs -f api
```

### Production startup

```bash
# 1. Set all environment variables in production secret store
# 2. Pull latest images
docker compose -f docker-compose.yml -f docker-compose.prod.yml pull

# 3. Run migrations (must succeed before API starts)
docker compose -f docker-compose.yml -f docker-compose.prod.yml run --rm migration

# 4. Start all services
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d

# 5. Verify health
curl https://your-domain/health/ready
```

---

## Migration Service

The migration service is a dedicated Docker container that runs `alembic upgrade head` and exits.

```yaml
migration:
  image: geostream-api:latest
  command: alembic upgrade head
  environment:
    DATABASE_URL: ...
  depends_on:
    postgres:
      condition: service_healthy
```

API and worker services declare:
```yaml
depends_on:
  migration:
    condition: service_completed_successfully
```

This prevents any service from starting against an incompatible schema.

**Migration failure behavior:**
- Migration container exits non-zero.
- All dependent services refuse to start.
- Deployment pipeline reports failure.
- Schema remains at previous version.
- Rollback by redeploying previous image.

---

## Health Check Verification

After deployment:

```bash
# Liveness
curl -f http://localhost:8000/health/live
# Expected: { "status": "alive" }

# Readiness (checks DB, Redis, Kafka)
curl -f http://localhost:8000/health/ready
# Expected: { "status": "ready", "checks": { "database": "ok", "redis": "ok", "kafka": "ok" } }
```

If readiness fails, check:
1. `docker compose logs migration` — migration must have succeeded.
2. `docker compose logs api` — startup errors.
3. `docker compose ps` — all required services healthy.

---

## Rollback Procedure

```bash
# 1. Identify the last good image tag (from CI/CD pipeline or image registry)
LAST_GOOD_TAG=v1.2.3

# 2. Update image tag in deployment config
# 3. Run migration downgrade if the new version introduced schema changes
#    CAUTION: Only downgrade if the migration was designed with a safe downgrade path
docker compose -f docker-compose.yml -f docker-compose.prod.yml run --rm migration alembic downgrade -1

# 4. Restart services with previous image
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --force-recreate api

# 5. Verify health
curl -f https://your-domain/health/ready
```

---

## Backup Strategy

### PostgreSQL Backups

**Automated daily backup script:** `scripts/backup_postgres.sh`

```bash
#!/bin/bash
set -euo pipefail
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
BACKUP_FILE="/backups/geostream_${TIMESTAMP}.sql.gz"
pg_dump $DATABASE_URL | gzip > "$BACKUP_FILE"
echo "Backup completed: $BACKUP_FILE"
# Verify backup is non-empty
[ -s "$BACKUP_FILE" ] || (echo "ERROR: Backup file is empty" && exit 1)
```

**Retention:** 30 days of daily backups.

**Point-in-time recovery:** PostgreSQL WAL archiving is enabled in production (`wal_level=replica`, `archive_mode=on`). WAL segments are shipped to S3/equivalent. This enables PITR to any point within the WAL archive window (default: 7 days).

### Backup Verification

Monthly restoration test procedure documented in `docs/runbook-restore.md`:

1. Restore backup to isolated `geostream-restore` database.
2. Run `alembic check` against restored DB.
3. Run `SELECT COUNT(*) FROM location_events` and compare with production.
4. Run `tests/integration/test_migrations.py` against restored DB.
5. Destroy restore database.

### RPO / RTO

| Metric | Target | Notes |
|---|---|---|
| RPO | < 1 hour | With WAL archiving, actual RPO is seconds |
| RTO | < 30 minutes | Time to restore from backup + verify + restart services |
| Data reconstructible from Kafka | 7 days | Within Kafka retention window, events can be replayed |
| Data not reconstructible | > 7 days if DB backup older | Kafka retention is 7 days; older data only from DB backup |

---

## CI/CD Pipeline (GitHub Actions)

The pipeline runs on every push and PR:

1. **Lint:** `ruff check .` and `ruff format --check .`
2. **Type check:** `mypy app/`
3. **Unit tests:** `pytest tests/unit/ -v`
4. **Integration tests:** Docker Compose spin-up with real PostgreSQL, Redis, Kafka; `pytest tests/integration/ -v`
5. **Migration test:** Fresh DB + `alembic upgrade head`; then run all integration tests
6. **Security scan:** `safety check -r requirements.txt`
7. **Container scan:** `trivy image geostream:$SHA`
8. **Build:** `docker build --target production -t geostream:$SHA .`
9. **Push:** Only on `main` branch; tag as `latest` and `$SHA`

No step uses `continue-on-error: true` for a business-logic step. `|| true` is never used to bypass a check.

---

## Monitoring and Alerting Setup

### Grafana Dashboards

| Dashboard | File |
|---|---|
| Event Ingestion Overview | `monitoring/grafana/dashboards/ingestion.json` |
| Kafka Consumer Lag | `monitoring/grafana/dashboards/kafka.json` |
| Geospatial Processing | `monitoring/grafana/dashboards/geo.json` |
| WebSocket Connections | `monitoring/grafana/dashboards/websocket.json` |
| Infrastructure | `monitoring/grafana/dashboards/infra.json` |

### Alert Rules (Alertmanager)

| Alert | Condition | Severity |
|---|---|---|
| HighConsumerLag | kafka_consumer_lag > 50000 for 5m | warning |
| CriticalConsumerLag | kafka_consumer_lag > 200000 for 2m | critical |
| IngestionFailureRate | events_rejected_total rate > 10% for 2m | warning |
| DeadLetterRate | dead_letter_messages_total rate > 0 for 60s | warning |
| DatabaseUnavailable | db_connection_errors_total > 0 for 15s | critical |
| KafkaUnavailable | kafka_producer_errors_total > 0 for 30s | critical |
| HighMemoryUsage | container_memory_usage > 80% for 10m | warning |
| DiskCapacityWarning | disk_usage_percent > 80% | warning |
| WorkerRestart | container_restarts_total increase > 3 in 10m | warning |
