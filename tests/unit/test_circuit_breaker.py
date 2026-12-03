"""Tests for the in-memory circuit breaker."""
from __future__ import annotations

import asyncio
import time
from unittest.mock import AsyncMock, patch

import pytest

from app.core.circuit_breaker import CircuitBreaker, CircuitOpenError, CircuitState


async def _ok(value=42):
    return value


async def _fail():
    raise RuntimeError("boom")


class TestCircuitBreakerInitialState:
    async def test_initial_state_is_closed(self):
        cb = CircuitBreaker()
        assert cb.state == CircuitState.CLOSED

    async def test_successful_call_keeps_circuit_closed(self):
        cb = CircuitBreaker()
        result = await cb.call(_ok(7))
        assert result == 7
        assert cb.state == CircuitState.CLOSED

    async def test_failures_increment_counter(self):
        cb = CircuitBreaker(failure_threshold=5)
        for _ in range(3):
            with pytest.raises(RuntimeError):
                await cb.call(_fail())
        assert cb.failure_count == 3
        assert cb.state == CircuitState.CLOSED


class TestCircuitBreakerOpening:
    async def test_threshold_reached_opens_circuit(self):
        cb = CircuitBreaker(failure_threshold=3)
        for _ in range(3):
            with pytest.raises(RuntimeError):
                await cb.call(_fail())
        assert cb.state == CircuitState.OPEN

    async def test_open_circuit_raises_circuit_open_error(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=60.0)
        with pytest.raises(RuntimeError):
            await cb.call(_fail())
        assert cb.state == CircuitState.OPEN
        with pytest.raises(CircuitOpenError):
            await cb.call(_ok())

    async def test_circuit_open_error_does_not_count_as_failure(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=60.0)
        with pytest.raises(RuntimeError):
            await cb.call(_fail())
        count_before = cb.failure_count
        with pytest.raises(CircuitOpenError):
            await cb.call(_ok())
        assert cb.failure_count == count_before


class TestCircuitBreakerHalfOpen:
    async def test_circuit_transitions_to_half_open_after_timeout(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=0.01)
        with pytest.raises(RuntimeError):
            await cb.call(_fail())
        assert cb.state == CircuitState.OPEN
        await asyncio.sleep(0.02)
        # Next call attempt should transition to HALF_OPEN and try the call
        result = await cb.call(_ok(99))
        assert result == 99
        assert cb.state == CircuitState.CLOSED

    async def test_successful_half_open_call_closes_circuit(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=0.01)
        with pytest.raises(RuntimeError):
            await cb.call(_fail())
        await asyncio.sleep(0.02)
        await cb.call(_ok())
        assert cb.state == CircuitState.CLOSED
        assert cb.failure_count == 0

    async def test_failed_half_open_call_reopens_circuit(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=0.01)
        with pytest.raises(RuntimeError):
            await cb.call(_fail())
        await asyncio.sleep(0.02)
        with pytest.raises(RuntimeError):
            await cb.call(_fail())
        assert cb.state == CircuitState.OPEN


class TestCircuitBreakerReset:
    async def test_reset_clears_failure_count(self):
        cb = CircuitBreaker(failure_threshold=5)
        for _ in range(3):
            with pytest.raises(RuntimeError):
                await cb.call(_fail())
        cb.reset()
        assert cb.failure_count == 0
        assert cb.state == CircuitState.CLOSED
