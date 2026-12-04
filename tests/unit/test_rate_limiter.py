"""Unit tests for app/services/rate_limiter.py — no real Redis required."""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError


def _make_redis(incr_return: int = 1, should_raise: bool = False):
    """Build a mock Redis that simulates pipeline().incrby().expire().execute()."""
    mock_pipeline = AsyncMock()
    mock_pipeline.incrby = AsyncMock(return_value=None)
    mock_pipeline.expire = AsyncMock(return_value=None)

    if should_raise:
        mock_pipeline.execute = AsyncMock(side_effect=RedisError("connection refused"))
    else:
        mock_pipeline.execute = AsyncMock(return_value=[incr_return, True])

    mock_redis = MagicMock()
    mock_redis.pipeline = MagicMock(return_value=mock_pipeline)
    mock_redis.get = AsyncMock(return_value=None)
    return mock_redis, mock_pipeline


class TestCheckAndIncrementRateLimit:
    @pytest.mark.asyncio
    async def test_under_limit_does_not_raise(self, valid_env):
        from app.services.rate_limiter import check_and_increment_rate_limit

        redis, _ = _make_redis(incr_return=100)
        # Default limit is 10000; 100 << 10000 → no exception
        await check_and_increment_rate_limit(redis, str(uuid.uuid4()))

    @pytest.mark.asyncio
    async def test_exactly_at_limit_does_not_raise(self, valid_env):
        from app.core.config import get_settings
        from app.services.rate_limiter import check_and_increment_rate_limit

        limit = get_settings().MAX_EVENTS_PER_MINUTE_PER_TENANT
        redis, _ = _make_redis(incr_return=limit)
        await check_and_increment_rate_limit(redis, str(uuid.uuid4()))

    @pytest.mark.asyncio
    async def test_over_limit_raises(self, valid_env):
        from app.core.config import get_settings
        from app.core.exceptions import RateLimitExceededError
        from app.services.rate_limiter import check_and_increment_rate_limit

        limit = get_settings().MAX_EVENTS_PER_MINUTE_PER_TENANT
        redis, _ = _make_redis(incr_return=limit + 1)
        with pytest.raises(RateLimitExceededError):
            await check_and_increment_rate_limit(redis, str(uuid.uuid4()))

    @pytest.mark.asyncio
    async def test_redis_error_fails_open(self, valid_env):
        from app.services.rate_limiter import check_and_increment_rate_limit

        redis, _ = _make_redis(should_raise=True)
        # Should NOT raise — fail open behavior
        await check_and_increment_rate_limit(redis, str(uuid.uuid4()))

    @pytest.mark.asyncio
    async def test_increment_by_batch_size(self, valid_env):
        from app.core.config import get_settings
        from app.core.exceptions import RateLimitExceededError
        from app.services.rate_limiter import check_and_increment_rate_limit

        limit = get_settings().MAX_EVENTS_PER_MINUTE_PER_TENANT
        # incrby(500) results in limit+1 total → over limit
        redis, mock_pipeline = _make_redis(incr_return=limit + 1)
        with pytest.raises(RateLimitExceededError):
            await check_and_increment_rate_limit(redis, str(uuid.uuid4()), increment_by=500)

    @pytest.mark.asyncio
    async def test_pipeline_incrby_called_with_batch_size(self, valid_env):
        from app.services.rate_limiter import check_and_increment_rate_limit

        redis, mock_pipeline = _make_redis(incr_return=1)
        tenant_id = str(uuid.uuid4())
        await check_and_increment_rate_limit(redis, tenant_id, increment_by=42)
        mock_pipeline.incrby.assert_called_once()
        call_args = mock_pipeline.incrby.call_args
        assert (
            call_args[0][1] == 42
            or (len(call_args[1]) > 0 and call_args[1].get("amount") == 42)
            or (len(call_args[0]) >= 2 and call_args[0][1] == 42)
        )


class TestGetCurrentRate:
    @pytest.mark.asyncio
    async def test_returns_integer_count(self, valid_env):
        from app.services.rate_limiter import get_current_rate

        redis = MagicMock()
        redis.get = AsyncMock(return_value=b"42")
        result = await get_current_rate(redis, str(uuid.uuid4()))
        assert result == 42

    @pytest.mark.asyncio
    async def test_returns_zero_for_missing_key(self, valid_env):
        from app.services.rate_limiter import get_current_rate

        redis = MagicMock()
        redis.get = AsyncMock(return_value=None)
        result = await get_current_rate(redis, str(uuid.uuid4()))
        assert result == 0

    @pytest.mark.asyncio
    async def test_returns_zero_on_redis_error(self, valid_env):
        from app.services.rate_limiter import get_current_rate

        redis = MagicMock()
        redis.get = AsyncMock(side_effect=RedisError("timeout"))
        result = await get_current_rate(redis, str(uuid.uuid4()))
        assert result == 0


class TestWindowKey:
    def test_window_key_format(self, valid_env):
        from app.services.rate_limiter import _window_key

        tenant_id = "tenant-abc-123"
        key = _window_key(tenant_id)
        parts = key.split(":")
        assert parts[0] == "rate_limit"
        assert parts[1] == tenant_id
        assert parts[2].isdigit()

    def test_window_key_same_minute_consistent(self, valid_env):
        from app.services.rate_limiter import _window_key

        tenant_id = str(uuid.uuid4())
        k1 = _window_key(tenant_id)
        k2 = _window_key(tenant_id)
        assert k1 == k2  # Same second → same window
