# geo_forge (GeoStream)

Real-time, multi-tenant geospatial event-processing engine built on an event-driven architecture with FastAPI, Apache Kafka, PostgreSQL/PostGIS, Redis, and a React + Leaflet live dashboard.

---

## Overview

GeoStream separates **event ingestion** from **asynchronous geospatial processing** using Apache Kafka as the durable boundary:

1. **API Gateway (`app/main.py`)** — FastAPI service handling JWT authentication, tenant isolation, rate limiting, Pydantic v2 validation, synchronous queries, WebSocket delivery, and Kafka event publishing.
2. **Geospatial Worker (`app/workers/geo_worker.py`)** — Consumes `location-events`, deduplicates and persists event history to `location_events`, updates `latest_device_locations`, and fans out to downstream topics.
3. **Geofence Worker (`app/workers/geofence_worker.py`)** — Evaluates point-in-polygon transitions against PostGIS/Redis-cached geofences and emits WebSocket alerts on boundary crossings.
4. **Analytics Worker (`app/workers/analytics_worker.py`)** — Aggregates spatial events into Uber H3 hexagonal cells and time windows with configurable late-event handling.
5. **Replay Worker (`app/workers/replay_worker.py`)** — Re-processes historical `location_events` ranges in isolation via replay jobs.
6. **Frontend (`frontend/`)** — React 18 + TypeScript + Vite + Leaflet UI for live device tracking, heatmaps, geofences, and analytics.

---

## Tech Stack

| Layer | Technology |
|---|---|
| **API & Workers** | Python 3.12+, FastAPI, Uvicorn, Pydantic v2, `aiokafka`, `structlog` |
| **Database & Spatial** | PostgreSQL 16 + PostGIS 3.4, SQLAlchemy 2 (asyncpg + GeoAlchemy2), Alembic, Shapely, Uber H3 |
| **Cache & Messaging** | Redis 7.2, Apache Kafka & ZooKeeper (Confluent 7.6) |
| **Security** | Argon2id (`argon2-cffi`), JWT (`PyJWT`), security headers & trusted-host middleware |
| **Observability** | Prometheus (`/metrics`), OpenTelemetry (`opentelemetry-*`), Grafana dashboards & alert rules |
| **Frontend** | React 18, TypeScript, Vite, Leaflet (`react-leaflet`), Axios |
| **Testing & Load** | `pytest`, `pytest-asyncio`, `ruff`, `mypy`, Locust, Autocannon |

---

## Project Structure

```text
geo_forge/
├── app/
│   ├── api/            # FastAPI routes, dependencies, and Pydantic schemas
│   ├── core/           # Settings, logging, exceptions, circuit breaker, metrics
│   ├── database/       # Async SQLAlchemy engine/session and Redis client
│   ├── domain/         # Domain modules (analytics, devices, events, geofences)
│   ├── kafka/          # Kafka producer and event schemas
│   ├── middleware/     # Security headers, trusted host, tracing, request metrics
│   ├── models/         # ORM models (tenants, users, devices, geofences, events, replay)
│   ├── observability/  # Prometheus metrics & OpenTelemetry setup
│   ├── services/       # Auth, device, ingestion, geofence, analytics, replay, rate limiter
│   ├── websocket/      # WebSocket connection manager & Kafka notification consumer
│   ├── workers/        # GeoWorker, GeofenceWorker, AnalyticsWorker, ReplayWorker
│   └── main.py         # FastAPI app factory & lifespan management
├── alembic/            # Database schema migrations
├── docker/             # Production/worker Dockerfiles, Nginx config, Postgres init script
├── docs/               # Architecture, system design, data flow, failure & security docs
├── frontend/           # React + Vite + Leaflet web application
├── load_tests/         # Autocannon load test scripts
├── monitoring/         # Prometheus config, alert rules, and Grafana provisioning
├── scripts/            # Kafka topic setup & PostgreSQL backup scripts
├── tests/              # Unit, integration, and performance tests
├── docker-compose.yml  # Local development stack
├── docker-compose.override.yml
├── docker-compose.prod.yml
├── locustfile.py       # Locust load-test scenarios
├── pyproject.toml      # Ruff, Mypy, and Pytest configuration
├── requirements.txt
└── requirements-dev.txt
```

---

## Quick Start (Docker Compose)

1. **Create your environment file:**
   ```bash
   cp .env.example .env
   ```
   Fill in required secrets in `.env` (`SECRET_KEY`, `POSTGRES_PASSWORD`, `REDIS_PASSWORD`). You can generate a secret key with:
   ```bash
   python -c "import secrets; print(secrets.token_hex(64))"
   ```

2. **Start the full stack (Postgres/PostGIS, Redis, ZooKeeper, Kafka, Alembic migrations, API, and Workers):**
   ```bash
   docker-compose up -d --build
   ```

3. **Verify health:**
   ```bash
   curl http://localhost:8000/health/live
   curl http://localhost:8000/health/ready
   ```
   - API Swagger docs (non-production): `http://localhost:8000/docs`
   - Prometheus metrics: `http://localhost:8000/metrics`
   - Dev override tools (`docker-compose.override.yml`): pgAdmin (`:5050`), Kafka UI (`:8080`), Prometheus (`:9090`), Grafana (`:3000`)

---

## Local Development & Frontend

### Backend
```bash
python -m venv .venv
# Activate venv, then:
pip install -r requirements.txt -r requirements-dev.txt
alembic upgrade head
uvicorn app.main:app --reload
```

### Frontend
```bash
cd frontend
npm install
npm run dev
```

---

## API Overview

| Prefix / Path | Description |
|---|---|
| `/health/live`, `/health/ready` | Liveness and readiness probes (DB, Redis, Kafka) |
| `/auth` | Tenant/user registration, login, and token refresh |
| `/users` | Current user profile endpoints |
| `/v1/devices` | Device registration and lookup |
| `/v1/events` | Location event ingestion into Kafka |
| `/v1/geofences` | Geofence CRUD (GeoJSON polygons) |
| `/v1/analytics` | Heatmaps, spatial aggregations, and processing lag |
| `/v1/replay` | Historical event replay job management |
| `/v1/ws` | Real-time WebSocket notification stream |
| `/metrics` | Prometheus metrics endpoint |

---

## Testing & Quality Checks

```bash
# Lint & formatting
ruff check app tests
ruff format --check app tests

# Static type checking
mypy app --ignore-missing-imports

# Unit tests
pytest tests/unit/ -v --tb=short

# Integration tests (requires Postgres/PostGIS, Redis, Kafka)
pytest tests/integration/ -v --tb=short
```

---

## Documentation

Detailed technical documentation is available in [`docs/`](docs/):
- [`docs/architecture.md`](docs/architecture.md) — Component boundaries, Kafka topics, and consistency model
- [`docs/system-design.md`](docs/system-design.md) — Stack rationale, ER diagram, and API contracts
- [`docs/data-flow.md`](docs/data-flow.md) — Ingestion, geofence, heatmap, replay, and WebSocket flows
- [`docs/event-processing.md`](docs/event-processing.md) — Ordering, watermarks, consumer groups, and DLQs
- [`docs/failure-model.md`](docs/failure-model.md) — Failure modes and recovery guarantees
- [`docs/security-model.md`](docs/security-model.md) — Threat model, JWT/Argon2id auth, and validation
- [`docs/deployment.md`](docs/deployment.md) — Environments, migrations, backups, and CI/CD
