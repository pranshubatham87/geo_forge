from __future__ import annotations

import asyncio

from fastapi import APIRouter, Response, status

from app.api.schemas.common import HealthStatus
from app.core.config import get_settings
from app.core.logging import get_logger
from app.database.redis import check_redis_health
from app.database.session import check_database_health

router = APIRouter(tags=["health"])
logger = get_logger(__name__)


@router.get(
    "/health/live",
    response_model=HealthStatus,
    summary="Liveness probe",
    description="Returns 200 if the process is alive. No dependency checks.",
)
async def liveness() -> HealthStatus:
    return HealthStatus(status="alive")


@router.get(
    "/health/ready",
    response_model=HealthStatus,
    summary="Readiness probe",
    description="Returns 200 if all critical dependencies are reachable, 503 otherwise.",
)
async def readiness(response: Response) -> HealthStatus:
    settings = get_settings()

    db_ok, redis_ok, kafka_ok = await asyncio.gather(
        check_database_health(),
        check_redis_health(),
        _check_kafka_health(settings.KAFKA_BOOTSTRAP_SERVERS),
    )

    checks = {"database": db_ok, "redis": redis_ok, "kafka": kafka_ok}
    all_healthy = all(checks.values())

    if not all_healthy:
        logger.warning("readiness_check_failed", checks=checks)
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return HealthStatus(status="degraded", checks=checks)

    return HealthStatus(status="ready", checks=checks)


async def _check_kafka_health(bootstrap_servers: str) -> bool:
    """
    TCP-level connectivity check: attempt to open a socket to the first broker.
    Does not authenticate or fetch metadata — just verifies reachability.
    """
    try:
        host, port_str = bootstrap_servers.split(",")[0].strip().rsplit(":", 1)
        port = int(port_str)
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=3.0,
        )
        writer.close()
        await writer.wait_closed()
        return True
    except Exception as exc:
        logger.warning("kafka_health_check_failed", error=str(exc))
        return False
