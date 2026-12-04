"""
Redis-based sliding-window rate limiter for per-tenant event ingestion.

Strategy: fixed one-minute window using INCR + EXPIRE.

Key schema:
  rate_limit:{tenant_id}:{window_epoch}
  where window_epoch = floor(unix_timestamp / 60)

TTL: 90 seconds (1.5 windows) so the key expires naturally after the window closes.

This is a fixed-window counter, not a sliding window. It is intentionally simple:
  - Easy to reason about under load.
  - Atomic via Redis INCR — no race conditions.
  - Allows up to 2× the limit across a window boundary in the worst case.
    (e.g. 10 000 events at the end of window N, 10 000 at the start of window N+1.)
  - For Phase 3 this is acceptable. A true sliding window using a sorted set
    would be introduced in Phase 8 if business requirements demand it.

Failure mode: if Redis is unavailable, rate limiting is skipped (fail open),
preventing Redis outage from blocking event ingestion. This is logged at WARNING level.
"""

from __future__ import annotations

import time

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.core.exceptions import RateLimitExceededError
from app.core.logging import get_logger

logger = get_logger(__name__)

_WINDOW_SECONDS = 60
_TTL_SECONDS = 90  # 1.5 windows — key expires safely after window closes


def _window_key(tenant_id: str) -> str:
    window = int(time.time()) // _WINDOW_SECONDS
    return f"rate_limit:{tenant_id}:{window}"


async def check_and_increment_rate_limit(
    redis: Redis,
    tenant_id: str,
    increment_by: int = 1,
) -> None:
    """
    Increment the per-tenant counter for the current minute window.

    Raises RateLimitExceededError if the new count exceeds the configured limit.
    Silently skips rate limiting if Redis is unavailable (fail open).

    Args:
        redis: Async Redis client.
        tenant_id: Tenant UUID as string.
        increment_by: Number of events being submitted (batch size).
    """
    limit = get_settings().MAX_EVENTS_PER_MINUTE_PER_TENANT
    key = _window_key(tenant_id)

    try:
        pipe = redis.pipeline()
        await pipe.incrby(key, increment_by)
        await pipe.expire(key, _TTL_SECONDS)
        results = await pipe.execute()
        new_count: int = results[0]
    except RedisError as exc:
        logger.warning(
            "rate_limit_redis_error",
            tenant_id=tenant_id,
            error=str(exc),
        )
        return  # Fail open — do not block ingestion on Redis unavailability

    if new_count > limit:
        logger.warning(
            "rate_limit_exceeded",
            tenant_id=tenant_id,
            count=new_count,
            limit=limit,
        )
        raise RateLimitExceededError(
            f"Rate limit exceeded: {new_count} events this minute "
            f"(limit: {limit}). Retry after the next minute window."
        )


async def get_current_rate(redis: Redis, tenant_id: str) -> int:
    """Return the current event count for this tenant's window (0 if unknown)."""
    key = _window_key(tenant_id)
    try:
        val = await redis.get(key)
        return int(val) if val is not None else 0
    except RedisError:
        return 0
