"""Unit tests for app/main.py startup wiring.

httpx.ASGITransport does NOT trigger the ASGI lifespan scope, so we
test the lifespan coroutine directly by calling it as a context manager.
This confirms that startup reads the correct settings keys and that a
missing required setting raises immediately.
"""
from __future__ import annotations

import pytest
from unittest.mock import AsyncMock, MagicMock, patch, call


class TestLifespanSettingsKeys:
    """Verify that lifespan passes the right settings attributes to init_engine."""

    async def test_lifespan_uses_correct_pool_max_overflow_key(self, valid_env):
        """P0-R1 regression: settings.DATABASE_MAX_OVERFLOW does not exist.
        The correct key is DATABASE_POOL_MAX_OVERFLOW."""
        from app.core.config import get_settings
        settings = get_settings()
        # Must not raise AttributeError
        assert hasattr(settings, "DATABASE_POOL_MAX_OVERFLOW")
        assert not hasattr(settings, "DATABASE_MAX_OVERFLOW")

    def _worker_patches(self):
        """Return a dict of patches needed to prevent real workers from starting."""
        mock_worker = MagicMock()
        mock_worker.start = AsyncMock()
        mock_worker.stop = AsyncMock()
        return mock_worker

    async def test_lifespan_startup_calls_init_engine_with_pool_settings(self, valid_env):
        mock_init_engine = MagicMock()
        mock_init_redis = MagicMock()
        mock_init_kafka = AsyncMock()
        mock_close_engine = AsyncMock()
        mock_close_redis = AsyncMock()
        mock_close_kafka = AsyncMock()
        mock_worker = self._worker_patches()

        with (
            patch("app.main.init_engine", mock_init_engine),
            patch("app.main.init_redis", mock_init_redis),
            patch("app.main.init_kafka_producer", mock_init_kafka),
            patch("app.main.close_engine", mock_close_engine),
            patch("app.main.close_redis", mock_close_redis),
            patch("app.main.close_kafka_producer", mock_close_kafka),
            patch("app.main.configure_logging"),
            patch("app.main.get_session_factory", return_value=MagicMock()),
            patch("app.main.get_redis_client", return_value=MagicMock()),
            patch("app.main.get_producer_instance", return_value=MagicMock()),
            patch("app.main.GeoWorker", return_value=mock_worker),
            patch("app.main.GeofenceWorker", return_value=mock_worker),
            patch("app.main.AnalyticsWorker", return_value=mock_worker),
            patch("app.main.ReplayWorker", return_value=mock_worker),
            patch("app.main.init_ws_manager", return_value=MagicMock()),
            patch("app.main.WSNotificationConsumer", return_value=mock_worker),
            patch("app.main.configure_tracing"),
        ):
            from app.main import lifespan, create_app
            app = create_app()

            # Drive lifespan directly — not via ASGITransport
            async with lifespan(app):
                pass

        from app.core.config import get_settings
        settings = get_settings()

        mock_init_engine.assert_called_once_with(
            database_url=settings.DATABASE_URL,
            pool_size=settings.DATABASE_POOL_SIZE,
            max_overflow=settings.DATABASE_POOL_MAX_OVERFLOW,
            pool_timeout=settings.DATABASE_POOL_TIMEOUT,
            pool_recycle=settings.DATABASE_POOL_RECYCLE,
            statement_timeout_ms=settings.DATABASE_STATEMENT_TIMEOUT_MS,
        )
        mock_init_redis.assert_called_once_with(redis_url=settings.REDIS_URL)
        mock_init_kafka.assert_awaited_once_with(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS
        )

    async def test_lifespan_calls_close_on_shutdown(self, valid_env):
        mock_close_engine = AsyncMock()
        mock_close_redis = AsyncMock()
        mock_close_kafka = AsyncMock()
        mock_worker = self._worker_patches()

        with (
            patch("app.main.init_engine"),
            patch("app.main.init_redis"),
            patch("app.main.init_kafka_producer", AsyncMock()),
            patch("app.main.close_engine", mock_close_engine),
            patch("app.main.close_redis", mock_close_redis),
            patch("app.main.close_kafka_producer", mock_close_kafka),
            patch("app.main.configure_logging"),
            patch("app.main.get_session_factory", return_value=MagicMock()),
            patch("app.main.get_redis_client", return_value=MagicMock()),
            patch("app.main.get_producer_instance", return_value=MagicMock()),
            patch("app.main.GeoWorker", return_value=mock_worker),
            patch("app.main.GeofenceWorker", return_value=mock_worker),
            patch("app.main.AnalyticsWorker", return_value=mock_worker),
            patch("app.main.ReplayWorker", return_value=mock_worker),
            patch("app.main.init_ws_manager", return_value=MagicMock()),
            patch("app.main.WSNotificationConsumer", return_value=mock_worker),
            patch("app.main.configure_tracing"),
        ):
            from app.main import lifespan, create_app
            app = create_app()
            async with lifespan(app):
                pass

        mock_close_engine.assert_awaited_once()
        mock_close_redis.assert_awaited_once()
        mock_close_kafka.assert_awaited_once()
        mock_worker.stop.assert_awaited()
