"""
Integration tests for analytics routes.

Uses app.dependency_overrides to inject mock DB — no real infrastructure.
"""
from __future__ import annotations

import uuid
import datetime as _dt
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient


# ---------------------------------------------------------------------------
# Module-level app fixture
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def app():
    import os
    os.environ.setdefault("SECRET_KEY", "a" * 64)
    os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
    os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    os.environ.setdefault("REDIS_URL", "redis://:p@localhost:6379/0")
    os.environ.setdefault("ENVIRONMENT", "testing")
    os.environ.setdefault("LOG_LEVEL", "DEBUG")

    from app.core.config import get_settings
    get_settings.cache_clear()
    get_settings()

    from app.main import create_app
    return create_app()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _now():
    return _dt.datetime.now(_dt.timezone.utc)


def _make_user(role: str = "read_only"):
    u = MagicMock()
    u.id = uuid.uuid4()
    u.tenant_id = uuid.uuid4()
    u.email = "analyst@acme.example"
    u.role = role
    u.is_active = True
    return u


def _make_access_token(user):
    from app.services.auth import create_access_token
    return create_access_token(
        user_id=user.id,
        tenant_id=user.tenant_id,
        role=user.role,
    )


def _make_session():
    session = AsyncMock()
    session.execute = AsyncMock(return_value=MagicMock())
    return session


def _db_override(session):
    async def _gen():
        yield session
    return _gen


# Common query params for time-range endpoints
_START = "2024-01-15T00:00:00+00:00"
_END = "2024-01-15T23:59:59+00:00"


# ---------------------------------------------------------------------------
# GET /v1/analytics/heatmap
# ---------------------------------------------------------------------------

class TestHeatmapEndpoint:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c

    async def test_heatmap_returns_200(self, app, client):
        """Happy path: returns 200 with heatmap response."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.api.schemas.analytics import HeatmapResponse

        user = _make_user()
        expected = HeatmapResponse(
            resolution=7,
            start_time=_dt.datetime(2024, 1, 15, 0, 0, tzinfo=_dt.timezone.utc),
            end_time=_dt.datetime(2024, 1, 15, 23, 59, 59, tzinfo=_dt.timezone.utc),
            cell_count=2,
            cells=[],
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch(
                "app.api.routes.analytics.get_heatmap", return_value=expected
            ):
                response = await client.get(
                    "/v1/analytics/heatmap",
                    params={"start_time": _START, "end_time": _END, "resolution": 7},
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        body = response.json()
        assert body["resolution"] == 7
        assert body["cell_count"] == 2

    async def test_heatmap_missing_start_time_returns_422(self, app, client):
        """Missing start_time query param → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user()
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.get(
                "/v1/analytics/heatmap",
                params={"end_time": _END},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_heatmap_unauthenticated_returns_401(self, app, client):
        """No auth header → 401."""
        response = await client.get(
            "/v1/analytics/heatmap",
            params={"start_time": _START, "end_time": _END},
        )
        assert response.status_code == 401

    async def test_heatmap_resolution_out_of_range_returns_422(self, app, client):
        """resolution > 15 → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user()
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.get(
                "/v1/analytics/heatmap",
                params={"start_time": _START, "end_time": _END, "resolution": 99},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422


# ---------------------------------------------------------------------------
# GET /v1/analytics/traffic
# ---------------------------------------------------------------------------

class TestTrafficEndpoint:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c

    async def test_traffic_returns_200(self, app, client):
        """Happy path: returns 200 with traffic response."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.api.schemas.analytics import BoundingBox, TrafficResponse

        user = _make_user()
        bbox = BoundingBox(min_lat=37.0, max_lat=38.0, min_lon=-123.0, max_lon=-122.0)
        expected = TrafficResponse(
            start_time=_dt.datetime(2024, 1, 15, 0, 0, tzinfo=_dt.timezone.utc),
            end_time=_dt.datetime(2024, 1, 15, 23, 59, 59, tzinfo=_dt.timezone.utc),
            bounding_box=bbox,
            total_events=42,
            unique_devices=5,
            avg_speed=12.5,
            max_speed=55.0,
            earliest_event=None,
            latest_event=None,
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch(
                "app.api.routes.analytics.get_traffic", return_value=expected
            ):
                response = await client.get(
                    "/v1/analytics/traffic",
                    params={
                        "start_time": _START,
                        "end_time": _END,
                        "min_lat": 37.0,
                        "max_lat": 38.0,
                        "min_lon": -123.0,
                        "max_lon": -122.0,
                    },
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        body = response.json()
        assert body["total_events"] == 42
        assert body["unique_devices"] == 5

    async def test_traffic_missing_bbox_param_returns_422(self, app, client):
        """Missing min_lat → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user()
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.get(
                "/v1/analytics/traffic",
                params={
                    "start_time": _START,
                    "end_time": _END,
                    # min_lat missing
                    "max_lat": 38.0,
                    "min_lon": -123.0,
                    "max_lon": -122.0,
                },
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_traffic_unauthenticated_returns_401(self, app, client):
        """No auth header → 401."""
        response = await client.get(
            "/v1/analytics/traffic",
            params={
                "start_time": _START,
                "end_time": _END,
                "min_lat": 37.0,
                "max_lat": 38.0,
                "min_lon": -123.0,
                "max_lon": -122.0,
            },
        )
        assert response.status_code == 401


# ---------------------------------------------------------------------------
# GET /v1/analytics/processing-lag
# ---------------------------------------------------------------------------

class TestProcessingLagEndpoint:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c

    async def test_lag_returns_200(self, app, client):
        """Happy path: returns 200 with lag response."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.api.schemas.analytics import ProcessingLagResponse

        user = _make_user()
        expected = ProcessingLagResponse(
            start_time=_dt.datetime(2024, 1, 15, 0, 0, tzinfo=_dt.timezone.utc),
            end_time=_dt.datetime(2024, 1, 15, 23, 59, 59, tzinfo=_dt.timezone.utc),
            event_count=1000,
            p50_seconds=0.42,
            p95_seconds=1.1,
            p99_seconds=2.3,
            avg_seconds=0.5,
            max_seconds=5.0,
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch(
                "app.api.routes.analytics.get_processing_lag", return_value=expected
            ):
                response = await client.get(
                    "/v1/analytics/processing-lag",
                    params={"start_time": _START, "end_time": _END},
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        body = response.json()
        assert body["event_count"] == 1000
        assert body["p50_seconds"] == pytest.approx(0.42)
        assert body["p95_seconds"] == pytest.approx(1.1)
        assert body["p99_seconds"] == pytest.approx(2.3)

    async def test_lag_missing_end_time_returns_422(self, app, client):
        """Missing end_time query param → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user()
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.get(
                "/v1/analytics/processing-lag",
                params={"start_time": _START},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_lag_unauthenticated_returns_401(self, app, client):
        """No auth header → 401."""
        response = await client.get(
            "/v1/analytics/processing-lag",
            params={"start_time": _START, "end_time": _END},
        )
        assert response.status_code == 401

    async def test_lag_no_data_returns_200_with_zero_count(self, app, client):
        """When no processed events exist in the interval, event_count = 0 and percentiles are null."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.api.schemas.analytics import ProcessingLagResponse

        user = _make_user()
        empty_resp = ProcessingLagResponse(
            start_time=_dt.datetime(2024, 1, 15, 0, 0, tzinfo=_dt.timezone.utc),
            end_time=_dt.datetime(2024, 1, 15, 23, 59, 59, tzinfo=_dt.timezone.utc),
            event_count=0,
            p50_seconds=None,
            p95_seconds=None,
            p99_seconds=None,
            avg_seconds=None,
            max_seconds=None,
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch(
                "app.api.routes.analytics.get_processing_lag", return_value=empty_resp
            ):
                response = await client.get(
                    "/v1/analytics/processing-lag",
                    params={"start_time": _START, "end_time": _END},
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        body = response.json()
        assert body["event_count"] == 0
        assert body["p50_seconds"] is None
