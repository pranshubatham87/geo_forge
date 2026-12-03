"""Integration tests for geofence routes.

Uses app.dependency_overrides to inject mock DB/Redis — no real infrastructure.
"""
from __future__ import annotations

import uuid
import datetime as _dt
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient


# ---------------------------------------------------------------------------
# Module-level app fixture (same pattern as test_device_routes)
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
# Mock helpers
# ---------------------------------------------------------------------------

def _now():
    return _dt.datetime.now(_dt.timezone.utc)


def _make_user(role: str = "admin"):
    u = MagicMock()
    u.id = uuid.uuid4()
    u.tenant_id = uuid.uuid4()
    u.email = "admin@acme.example"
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


def _make_geofence(tenant_id=None, **overrides):
    gf = MagicMock()
    gf.id = uuid.uuid4()
    gf.tenant_id = tenant_id or uuid.uuid4()
    gf.name = "Test Zone"
    gf.vertex_count = 5
    gf.area_sq_meters = 1234.5
    gf.is_active = True
    gf.created_at = _now()
    gf.updated_at = _now()
    for k, v in overrides.items():
        setattr(gf, k, v)
    return gf


def _make_session(scalar_returns=None, scalars_returns=None, scalar_one_returns=None):
    session = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.add = MagicMock()
    session.flush = AsyncMock()

    scalar_idx = [0]
    scalars_idx = [0]
    scalar_one_idx = [0]

    _scalar_returns = scalar_returns or []
    _scalars_returns = scalars_returns or []
    _scalar_one_returns = scalar_one_returns or []

    async def execute_side_effect(query, params=None):
        result = MagicMock()

        if _scalars_returns and scalars_idx[0] < len(_scalars_returns):
            sc = MagicMock()
            sc.all = MagicMock(return_value=_scalars_returns[scalars_idx[0]])
            result.scalars = MagicMock(return_value=sc)
            scalars_idx[0] += 1
        if _scalar_returns and scalar_idx[0] < len(_scalar_returns):
            result.scalar_one_or_none = MagicMock(return_value=_scalar_returns[scalar_idx[0]])
            scalar_idx[0] += 1
        if _scalar_one_returns and scalar_one_idx[0] < len(_scalar_one_returns):
            result.scalar_one = MagicMock(return_value=_scalar_one_returns[scalar_one_idx[0]])
            scalar_one_idx[0] += 1

        return result

    session.execute = AsyncMock(side_effect=execute_side_effect)

    async def _refresh(obj):
        now = _now()
        for attr in ("created_at", "updated_at"):
            if getattr(obj, attr, None) is None:
                try:
                    setattr(obj, attr, now)
                except AttributeError:
                    pass

    session.refresh = _refresh
    return session


def _db_override(session):
    async def _gen():
        yield session
    return _gen


def _redis_override(redis):
    async def _dep():
        return redis
    return _dep


def _make_redis():
    r = MagicMock()
    r.delete = AsyncMock(return_value=1)
    r.set = AsyncMock(return_value=True)
    r.get = AsyncMock(return_value=None)
    return r


# ---------------------------------------------------------------------------
# Valid GeoJSON polygon for tests
# ---------------------------------------------------------------------------

_VALID_POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [
            [-122.42, 37.77],
            [-122.41, 37.77],
            [-122.41, 37.78],
            [-122.42, 37.78],
            [-122.42, 37.77],  # closed
        ]
    ],
}


# ---------------------------------------------------------------------------
# POST /v1/geofences — create
# ---------------------------------------------------------------------------

class TestCreateGeofence:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c

    async def test_create_geofence_returns_201(self, app, client):
        """Happy path: valid polygon → 201 with geofence response."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.database.redis import get_redis

        user = _make_user(role="write")
        session = _make_session()
        redis = _make_redis()

        gf = _make_geofence(tenant_id=user.tenant_id)

        # Patch create_geofence service to return a known response
        from app.api.schemas.geofence import GeofenceResponse
        expected = GeofenceResponse(
            id=gf.id,
            tenant_id=user.tenant_id,
            name="Test Zone",
            geometry=_VALID_POLYGON,
            vertex_count=5,
            area_sq_meters=0.0,
            is_active=True,
            created_at=_now(),
            updated_at=_now(),
        )

        import app.services.geofence as svc

        async def mock_create(request, current_user, db, redis):
            return expected

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(session)
        app.dependency_overrides[get_redis] = _redis_override(redis)

        try:
            with __import__("unittest.mock", fromlist=["patch"]).patch(
                "app.api.routes.geofences.create_geofence", side_effect=mock_create
            ):
                response = await client.post(
                    "/v1/geofences",
                    json={"name": "Test Zone", "geometry": _VALID_POLYGON},
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 201
        body = response.json()
        assert body["name"] == "Test Zone"

    async def test_create_geofence_missing_name_returns_422(self, app, client):
        """Missing 'name' field → 422 Unprocessable Entity."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.database.redis import get_redis

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())
        app.dependency_overrides[get_redis] = _redis_override(_make_redis())

        try:
            response = await client.post(
                "/v1/geofences",
                json={"geometry": _VALID_POLYGON},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_create_geofence_unclosed_ring_returns_422(self, app, client):
        """Unclosed ring (first != last coord) → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.database.redis import get_redis

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())
        app.dependency_overrides[get_redis] = _redis_override(_make_redis())

        unclosed_polygon = {
            "type": "Polygon",
            "coordinates": [
                [
                    [-122.42, 37.77],
                    [-122.41, 37.77],
                    [-122.41, 37.78],
                    [-122.42, 37.78],
                    # NOT closed: last != first
                    [-122.43, 37.75],
                ]
            ],
        }

        try:
            response = await client.post(
                "/v1/geofences",
                json={"name": "Bad Zone", "geometry": unclosed_polygon},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_create_geofence_too_few_coords_returns_422(self, app, client):
        """Ring with only 3 coordinates (< 4) → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.database.redis import get_redis

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())
        app.dependency_overrides[get_redis] = _redis_override(_make_redis())

        too_few = {
            "type": "Polygon",
            "coordinates": [
                [
                    [-122.42, 37.77],
                    [-122.41, 37.77],
                    [-122.42, 37.77],  # 3 coords only
                ]
            ],
        }

        try:
            response = await client.post(
                "/v1/geofences",
                json={"name": "Bad Zone", "geometry": too_few},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_create_geofence_read_only_role_returns_403(self, app, client):
        """read_only role cannot create geofences → 403."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.database.redis import get_redis

        user = _make_user(role="read_only")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())
        app.dependency_overrides[get_redis] = _redis_override(_make_redis())

        try:
            response = await client.post(
                "/v1/geofences",
                json={"name": "Test Zone", "geometry": _VALID_POLYGON},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 403

    async def test_create_geofence_longitude_out_of_bounds_returns_422(self, app, client):
        """Longitude > 180 → 422."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.database.redis import get_redis

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())
        app.dependency_overrides[get_redis] = _redis_override(_make_redis())

        bad_polygon = {
            "type": "Polygon",
            "coordinates": [
                [
                    [999.0, 37.77],
                    [-122.41, 37.77],
                    [-122.41, 37.78],
                    [-122.42, 37.78],
                    [999.0, 37.77],
                ]
            ],
        }

        try:
            response = await client.post(
                "/v1/geofences",
                json={"name": "Bad Zone", "geometry": bad_polygon},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422


# ---------------------------------------------------------------------------
# GET /v1/geofences — list
# ---------------------------------------------------------------------------

class TestListGeofences:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c

    async def test_list_geofences_returns_200(self, app, client):
        """Happy path: returns a list of geofences."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="read_only")

        import app.services.geofence as svc
        from app.api.schemas.geofence import GeofenceResponse

        gf_resp = GeofenceResponse(
            id=uuid.uuid4(),
            tenant_id=user.tenant_id,
            name="Zone A",
            geometry=_VALID_POLYGON,
            vertex_count=5,
            area_sq_meters=100.0,
            is_active=True,
            created_at=_now(),
            updated_at=_now(),
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with __import__("unittest.mock", fromlist=["patch"]).patch(
                "app.api.routes.geofences.list_geofences", return_value=[gf_resp]
            ):
                response = await client.get(
                    "/v1/geofences",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        body = response.json()
        assert isinstance(body, list)
        assert body[0]["name"] == "Zone A"

    async def test_list_geofences_unauthenticated_returns_401(self, app, client):
        """No auth header → 401."""
        response = await client.get("/v1/geofences")
        assert response.status_code == 401


# ---------------------------------------------------------------------------
# GET /v1/geofences/{geofence_id}/events — transition events
# ---------------------------------------------------------------------------

class TestGetGeofenceEvents:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c

    async def test_get_events_returns_200_with_items(self, app, client):
        """Happy path: returns transition events list."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        import app.services.geofence as svc
        from app.api.schemas.geofence import (
            GeofenceTransitionEventResponse,
            GeofenceTransitionListResponse,
        )

        user = _make_user(role="read_only")
        geofence_id = uuid.uuid4()

        event_resp = GeofenceTransitionEventResponse(
            id=uuid.uuid4(),
            device_id=uuid.uuid4(),
            geofence_id=geofence_id,
            tenant_id=user.tenant_id,
            transition_type="ENTER",
            event_timestamp=_now(),
            created_at=_now(),
        )
        list_resp = GeofenceTransitionListResponse(
            items=[event_resp], total=1, limit=50, offset=0
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with __import__("unittest.mock", fromlist=["patch"]).patch(
                "app.api.routes.geofences.get_geofence_events", return_value=list_resp
            ):
                response = await client.get(
                    f"/v1/geofences/{geofence_id}/events",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        body = response.json()
        assert body["total"] == 1
        assert body["items"][0]["transition_type"] == "ENTER"

    async def test_get_events_nonexistent_geofence_returns_404(self, app, client):
        """Service returns None (geofence not found / wrong tenant) → 404."""
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="read_only")
        geofence_id = uuid.uuid4()

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with __import__("unittest.mock", fromlist=["patch"]).patch(
                "app.api.routes.geofences.get_geofence_events", return_value=None
            ):
                response = await client.get(
                    f"/v1/geofences/{geofence_id}/events",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 404
