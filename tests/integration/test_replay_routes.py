"""Integration tests for replay routes."""
from __future__ import annotations

import uuid
import datetime as _dt
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient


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
    from app.api.routes.replay import router as replay_router

    app = create_app()
    # replay_router not yet wired in main.py (pending Phase 6 merge) — register here
    app.include_router(replay_router)
    return app


def _now():
    return _dt.datetime.now(_dt.timezone.utc)


def _make_user(role: str = "write"):
    u = MagicMock()
    u.id = uuid.uuid4()
    u.tenant_id = uuid.uuid4()
    u.email = "ops@acme.example"
    u.role = role
    u.is_active = True
    return u


def _make_access_token(user):
    from app.services.auth import create_access_token
    return create_access_token(user_id=user.id, tenant_id=user.tenant_id, role=user.role)


def _make_session():
    s = AsyncMock()
    s.execute = AsyncMock(return_value=MagicMock())
    return s


def _db_override(session):
    async def _gen():
        yield session
    return _gen


def _make_job_response(user, **overrides):
    from app.api.schemas.replay import ReplayJobResponse
    defaults = dict(
        id=uuid.uuid4(),
        tenant_id=user.tenant_id,
        created_by=user.id,
        stream_id="default",
        source_start=_dt.datetime(2024, 1, 15, 0, 0, tzinfo=_dt.timezone.utc),
        source_end=_dt.datetime(2024, 1, 15, 23, 59, tzinfo=_dt.timezone.utc),
        status="PENDING",
        events_processed=0,
        events_total=None,
        error_message=None,
        started_at=None,
        completed_at=None,
        last_checkpoint_at=None,
        created_at=_now(),
    )
    defaults.update(overrides)
    return ReplayJobResponse(**defaults)


_START = "2024-01-15T00:00:00+00:00"
_END = "2024-01-15T23:59:59+00:00"
_VALID_BODY = {"source_start": _START, "source_end": _END}


class TestCreateReplayJob:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c

    async def test_create_replay_job_returns_201(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="write")
        expected = _make_job_response(user)

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch("app.api.routes.replay.create_replay_job", return_value=expected):
                response = await client.post(
                    "/v1/replay",
                    json=_VALID_BODY,
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 201
        assert response.json()["status"] == "PENDING"

    async def test_create_replay_job_start_after_end_returns_422(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.post(
                "/v1/replay",
                json={"source_start": _END, "source_end": _START},
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_create_replay_job_range_too_large_returns_422(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.post(
                "/v1/replay",
                json={
                    "source_start": "2024-01-01T00:00:00+00:00",
                    "source_end": "2024-03-01T00:00:00+00:00",  # 60 days
                },
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 422

    async def test_create_replay_job_read_only_role_returns_403(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="read_only")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            response = await client.post(
                "/v1/replay",
                json=_VALID_BODY,
                headers={"Authorization": f"Bearer {_make_access_token(user)}"},
            )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 403


class TestGetReplayJob:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c

    async def test_get_replay_job_returns_200(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="read_only")
        job_id = uuid.uuid4()
        expected = _make_job_response(user, id=job_id)

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch("app.api.routes.replay.get_replay_job", return_value=expected):
                response = await client.get(
                    f"/v1/replay/{job_id}",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        assert response.json()["id"] == str(job_id)

    async def test_get_replay_job_not_found_returns_404(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="read_only")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch("app.api.routes.replay.get_replay_job", return_value=None):
                response = await client.get(
                    f"/v1/replay/{uuid.uuid4()}",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 404


class TestListReplayJobs:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c

    async def test_list_replay_jobs_returns_200(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db
        from app.api.schemas.replay import ReplayJobListResponse

        user = _make_user(role="read_only")
        expected = ReplayJobListResponse(
            items=[_make_job_response(user)], total=1, limit=50, offset=0
        )

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch("app.api.routes.replay.list_replay_jobs", return_value=expected):
                response = await client.get(
                    "/v1/replay",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        assert response.json()["total"] == 1

    async def test_list_replay_jobs_unauthenticated_returns_401(self, app, client):
        response = await client.get("/v1/replay")
        assert response.status_code == 401


class TestCancelReplayJob:
    @pytest_asyncio.fixture
    async def client(self, app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
            yield c

    async def test_cancel_replay_job_returns_200(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="write")
        job_id = uuid.uuid4()
        expected = _make_job_response(user, id=job_id, status="INTERRUPTED")

        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch("app.api.routes.replay.cancel_replay_job", return_value=expected):
                response = await client.delete(
                    f"/v1/replay/{job_id}",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 200
        assert response.json()["status"] == "INTERRUPTED"

    async def test_cancel_replay_job_not_found_returns_404(self, app, client):
        from app.api.dependencies.auth import get_current_user
        from app.database.session import get_db

        user = _make_user(role="write")
        app.dependency_overrides[get_current_user] = lambda: user
        app.dependency_overrides[get_db] = _db_override(_make_session())

        try:
            with patch("app.api.routes.replay.cancel_replay_job", return_value=None):
                response = await client.delete(
                    f"/v1/replay/{uuid.uuid4()}",
                    headers={"Authorization": f"Bearer {_make_access_token(user)}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert response.status_code == 404
