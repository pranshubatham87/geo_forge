"""Integration tests for health endpoints.

These tests use httpx AsyncClient against the FastAPI app without real
infrastructure — dependencies are mocked to verify endpoint behavior in
both healthy and degraded states.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient


@pytest.fixture
def app_with_mocks(valid_env):
    """Create the FastAPI app with lifespan bypassed."""
    from app.core.config import get_settings

    get_settings()  # warm the cache with valid_env

    # Import app.main BEFORE patching so patch() can resolve the module namespace.
    import app.main as _app_main  # noqa: F401

    with (
        patch("app.main.init_engine"),
        patch("app.main.init_redis"),
        patch("app.main.close_engine", new_callable=AsyncMock),
        patch("app.main.close_redis", new_callable=AsyncMock),
        patch("app.main.configure_logging"),
    ):
        from app.main import create_app

        return create_app()


@pytest_asyncio.fixture
async def client(app_with_mocks):
    async with AsyncClient(
        transport=ASGITransport(app=app_with_mocks), base_url="http://test"
    ) as ac:
        yield ac


@pytest.mark.asyncio
class TestLiveness:
    async def test_liveness_returns_200(self, client):
        response = await client.get("/health/live")
        assert response.status_code == 200

    async def test_liveness_body(self, client):
        response = await client.get("/health/live")
        assert response.json() == {"status": "alive", "checks": None}


@pytest.mark.asyncio
class TestReadiness:
    async def test_all_healthy_returns_200(self, client):
        with (
            patch(
                "app.api.routes.health.check_database_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health.check_redis_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health._check_kafka_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
        ):
            response = await client.get("/health/ready")
        assert response.status_code == 200
        body = response.json()
        assert body["status"] == "ready"
        assert body["checks"] == {"database": True, "redis": True, "kafka": True}

    async def test_db_down_returns_503(self, client):
        with (
            patch(
                "app.api.routes.health.check_database_health",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch(
                "app.api.routes.health.check_redis_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health._check_kafka_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
        ):
            response = await client.get("/health/ready")
        assert response.status_code == 503
        body = response.json()
        assert body["status"] == "degraded"
        assert body["checks"]["database"] is False

    async def test_redis_down_returns_503(self, client):
        with (
            patch(
                "app.api.routes.health.check_database_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health.check_redis_health",
                new_callable=AsyncMock,
                return_value=False,
            ),
            patch(
                "app.api.routes.health._check_kafka_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
        ):
            response = await client.get("/health/ready")
        assert response.status_code == 503
        assert response.json()["checks"]["redis"] is False

    async def test_kafka_down_returns_503(self, client):
        with (
            patch(
                "app.api.routes.health.check_database_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health.check_redis_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health._check_kafka_health",
                new_callable=AsyncMock,
                return_value=False,
            ),
        ):
            response = await client.get("/health/ready")
        assert response.status_code == 503
        assert response.json()["checks"]["kafka"] is False

    async def test_correlation_id_in_response(self, client):
        with (
            patch(
                "app.api.routes.health.check_database_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health.check_redis_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health._check_kafka_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
        ):
            response = await client.get("/health/ready", headers={"X-Correlation-ID": "test-123"})
        assert response.headers["X-Correlation-ID"] == "test-123"

    async def test_correlation_id_generated_if_absent(self, client):
        with (
            patch(
                "app.api.routes.health.check_database_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health.check_redis_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
            patch(
                "app.api.routes.health._check_kafka_health",
                new_callable=AsyncMock,
                return_value=True,
            ),
        ):
            response = await client.get("/health/ready")
        assert "X-Correlation-ID" in response.headers
        assert len(response.headers["X-Correlation-ID"]) > 0
