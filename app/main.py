from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from typing import AsyncGenerator

import structlog
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.api.routes import auth, health, users
from app.api.routes.analytics import router as analytics_router
from app.api.routes.devices import router as devices_router
from app.api.routes.events import router as events_router
from app.api.routes.geofences import router as geofences_router
from app.core.config import get_settings
from app.core.exceptions import register_exception_handlers
from app.core.logging import configure_logging, get_logger
from app.database.redis import close_redis, get_redis_client, init_redis
from app.database.session import close_engine, get_session_factory, init_engine
from app.kafka.producer import (
    close_kafka_producer,
    get_producer_instance,
    init_kafka_producer,
)
from app.api.routes.metrics import router as metrics_router
from app.api.routes.replay import router as replay_router
from app.api.routes.ws import router as ws_router
from app.websocket.manager import init_ws_manager
from app.websocket.consumer import WSNotificationConsumer
from app.middleware.request_metrics import RequestMetricsMiddleware
from app.middleware.security import SecurityHeadersMiddleware, TrustedHostMiddleware
from app.middleware.tracing import configure_tracing, instrument_fastapi
from app.workers.analytics_worker import AnalyticsWorker
from app.workers.geo_worker import GeoWorker
from app.workers.geofence_worker import GeofenceWorker
from app.workers.replay_worker import ReplayWorker

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    settings = get_settings()
    configure_logging(settings.LOG_LEVEL, settings.ENVIRONMENT)

    startup_log = get_logger(__name__)
    startup_log.info(
        "geostream_starting",
        environment=settings.ENVIRONMENT,
        log_level=settings.LOG_LEVEL,
    )

    configure_tracing(
        service_name="geostream-api",
        otlp_endpoint=settings.OTEL_EXPORTER_OTLP_ENDPOINT or "",
    )

    init_engine(
        database_url=settings.DATABASE_URL,
        pool_size=settings.DATABASE_POOL_SIZE,
        max_overflow=settings.DATABASE_POOL_MAX_OVERFLOW,
        pool_timeout=settings.DATABASE_POOL_TIMEOUT,
        pool_recycle=settings.DATABASE_POOL_RECYCLE,
        statement_timeout_ms=settings.DATABASE_STATEMENT_TIMEOUT_MS,
    )
    init_redis(redis_url=settings.REDIS_URL)
    await init_kafka_producer(bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS)

    # Start Kafka workers as asyncio background tasks
    geo_worker = GeoWorker(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        session_factory=get_session_factory(),
        kafka_producer=get_producer_instance(),
    )
    geofence_worker = GeofenceWorker(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        session_factory=get_session_factory(),
        redis=get_redis_client(),
        kafka_producer=get_producer_instance(),
    )
    analytics_worker = AnalyticsWorker(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        session_factory=get_session_factory(),
    )
    replay_worker = ReplayWorker(session_factory=get_session_factory())
    ws_manager = init_ws_manager()
    ws_consumer = WSNotificationConsumer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        manager=ws_manager,
    )
    await geo_worker.start()
    await geofence_worker.start()
    await analytics_worker.start()
    await replay_worker.start()
    await ws_consumer.start()

    startup_log.info("geostream_started")

    yield

    startup_log.info("geostream_shutting_down")
    await geo_worker.stop()
    await geofence_worker.stop()
    await analytics_worker.stop()
    await replay_worker.stop()
    await ws_consumer.stop()
    await close_kafka_producer()
    await close_engine()
    await close_redis()
    startup_log.info("geostream_stopped")


def create_app() -> FastAPI:
    settings = get_settings()

    app = FastAPI(
        title="GeoStream API",
        description="Real-time geospatial event-processing engine",
        version="1.0.0",
        docs_url="/docs" if settings.ENVIRONMENT != "production" else None,
        redoc_url="/redoc" if settings.ENVIRONMENT != "production" else None,
        openapi_url="/openapi.json" if settings.ENVIRONMENT != "production" else None,
        lifespan=lifespan,
    )

    app.add_middleware(RequestMetricsMiddleware)
    app.add_middleware(SecurityHeadersMiddleware)
    app.add_middleware(
        TrustedHostMiddleware,
        allowed_hosts=[],
        environment=settings.ENVIRONMENT,
    )

    @app.middleware("http")
    async def correlation_id_middleware(request: Request, call_next):  # type: ignore[no-untyped-def]
        correlation_id = request.headers.get("X-Correlation-ID") or str(uuid.uuid4())
        with structlog.contextvars.bound_contextvars(
            correlation_id=correlation_id,
            method=request.method,
            path=request.url.path,
        ):
            response = await call_next(request)
            response.headers["X-Correlation-ID"] = correlation_id
            return response

    instrument_fastapi(app, environment=settings.ENVIRONMENT)
    register_exception_handlers(app)
    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(users.router)
    app.include_router(devices_router)
    app.include_router(events_router)
    app.include_router(geofences_router)
    app.include_router(analytics_router)
    app.include_router(replay_router)
    app.include_router(ws_router)
    app.include_router(metrics_router)

    return app


app = create_app()
