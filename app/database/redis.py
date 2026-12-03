from __future__ import annotations

from typing import Optional

import redis.asyncio as aioredis
from redis.asyncio import Redis
from redis.asyncio.connection import ConnectionPool
from redis.exceptions import RedisError

from app.core.logging import get_logger

logger = get_logger(__name__)

# Module-level singleton — initialised in lifespan.
_redis: Optional[Redis] = None


def init_redis(
    redis_url: str,
    max_connections: int = 50,
    socket_timeout: float = 3.0,
    socket_connect_timeout: float = 3.0,
) -> Redis:
    """
    Create and configure the async Redis client.
    Called once from the app lifespan.
    """
    global _redis

    pool = ConnectionPool.from_url(
        redis_url,
        max_connections=max_connections,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_connect_timeout,
        decode_responses=True,
    )
    _redis = Redis(connection_pool=pool)
    logger.info("redis_client_initialized", max_connections=max_connections)
    return _redis


async def close_redis() -> None:
    """Close all Redis connections. Called from lifespan teardown."""
    global _redis
    if _redis is not None:
        await _redis.aclose()
        logger.info("redis_client_closed")
        _redis = None


async def get_redis() -> Redis:
    """
    FastAPI dependency that returns the Redis client.

    Raises RuntimeError if called before init_redis().
    The caller is responsible for handling RedisError exceptions.
    """
    if _redis is None:
        raise RuntimeError(
            "Redis client has not been initialized. "
            "Ensure init_redis() is called in the app lifespan."
        )
    return _redis


def get_redis_client() -> Redis:
    """Return the Redis client for use outside FastAPI (e.g., Kafka workers)."""
    if _redis is None:
        raise RuntimeError(
            "Redis client has not been initialized. "
            "Ensure init_redis() is called in the app lifespan."
        )
    return _redis


async def check_redis_health() -> bool:
    """
    Lightweight health check: send PING and verify PONG response.
    Returns True if healthy, False if not.
    Does NOT raise — callers interpret the bool.
    """
    if _redis is None:
        return False
    try:
        response = await _redis.ping()
        return response is True
    except (RedisError, Exception) as exc:
        logger.warning("redis_health_check_failed", error=str(exc))
        return False
