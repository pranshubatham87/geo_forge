"""Integration tests for auth routes and /users/me.

Uses FastAPI's app.dependency_overrides to inject mock DB sessions —
the correct pattern for testing routes without a live database.
"""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

# ---------------------------------------------------------------------------
# App fixture — shared by all tests in this module
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def app(tmp_path_factory):
    """
    Build the FastAPI app once per module.

    We set env vars directly (can't use monkeypatch at module scope) and
    import app.main so patch() can resolve its namespace.
    """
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

    import app.main as _m  # noqa: F401 — ensures module is loaded before patch
    from app.main import create_app

    return create_app()


# ---------------------------------------------------------------------------
# Session mock helpers
# ---------------------------------------------------------------------------


def _make_session(*execute_returns):
    """Return an AsyncSession mock whose execute() yields results in order."""
    import datetime as _dt

    session = AsyncMock()
    session.commit = AsyncMock()
    session.rollback = AsyncMock()
    session.add = MagicMock()
    session.execute = AsyncMock(side_effect=list(execute_returns))

    async def _refresh(obj):
        now = _dt.datetime.now(_dt.UTC)
        if getattr(obj, "created_at", None) is None:
            object.__setattr__(obj, "created_at", now) if hasattr(
                type(obj), "__slots__"
            ) else setattr(obj, "created_at", now)
        if getattr(obj, "updated_at", None) is None:
            try:
                setattr(obj, "updated_at", now)
            except AttributeError:
                pass

    session.refresh = _refresh
    return session


def _scalar(value):
    """Return a mock execute result whose scalar_one_or_none() returns value."""
    r = MagicMock()
    r.scalar_one_or_none.return_value = value
    return r


def _db_override(session):
    """FastAPI dependency override factory that yields the given session."""

    async def _gen():
        yield session

    return _gen


def _make_user(role: str = "admin"):
    from app.services.auth import hash_password

    u = MagicMock()
    u.id = uuid.uuid4()
    u.tenant_id = uuid.uuid4()
    u.email = "admin@acme.example"
    u.hashed_password = hash_password("SecurePass123")
    u.role = role
    u.is_active = True
    u.last_login = None
    u.created_at = __import__("datetime").datetime(2024, 1, 1)
    return u


def _make_tenant(user=None):
    t = MagicMock()
    t.id = user.tenant_id if user else uuid.uuid4()
    t.is_active = True
    return t


# ---------------------------------------------------------------------------
# POST /auth/register
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRegister:
    @pytest_asyncio.fixture
    async def client(self, app):
        from app.database.session import get_db

        session = _make_session()
        app.dependency_overrides[get_db] = _db_override(session)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            yield ac
        app.dependency_overrides.clear()

    async def test_register_success_returns_201(self, client):
        resp = await client.post(
            "/auth/register",
            json={
                "tenant_name": "Acme Corp",
                "tenant_slug": "acme-corp",
                "email": "admin@acme.example",
                "password": "SecurePass123",
            },
        )
        assert resp.status_code == 201
        body = resp.json()
        assert body["tenant"]["slug"] == "acme-corp"
        assert body["user"]["email"] == "admin@acme.example"
        assert body["user"]["role"] == "admin"
        assert "hashed_password" not in str(body)

    async def test_register_password_too_short_returns_422(self, client):
        resp = await client.post(
            "/auth/register",
            json={
                "tenant_name": "X",
                "tenant_slug": "x-slug",
                "email": "a@b.com",
                "password": "Short1",
            },
        )
        assert resp.status_code == 422

    async def test_register_weak_password_no_uppercase_returns_422(self, client):
        resp = await client.post(
            "/auth/register",
            json={
                "tenant_name": "X",
                "tenant_slug": "x-slug",
                "email": "a@b.com",
                "password": "alllowercaselong1",
            },
        )
        assert resp.status_code == 422

    async def test_register_invalid_slug_uppercase_returns_422(self, client):
        resp = await client.post(
            "/auth/register",
            json={
                "tenant_name": "X",
                "tenant_slug": "UPPERCASE-SLUG",
                "email": "a@b.com",
                "password": "ValidPass1",
            },
        )
        assert resp.status_code == 422

    async def test_register_duplicate_slug_returns_409(self, app):
        from sqlalchemy.exc import IntegrityError

        from app.database.session import get_db

        session = AsyncMock()
        session.add = MagicMock()
        session.commit = AsyncMock(
            side_effect=IntegrityError(
                "duplicate key",
                params=None,
                orig=Exception("uq_tenants_slug"),
            )
        )
        session.rollback = AsyncMock()

        app.dependency_overrides[get_db] = _db_override(session)
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post(
                    "/auth/register",
                    json={
                        "tenant_name": "Acme",
                        "tenant_slug": "acme-corp",
                        "email": "new@acme.example",
                        "password": "SecurePass123",
                    },
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 409
        assert "slug" in resp.json()["error"]["message"].lower()


# ---------------------------------------------------------------------------
# POST /auth/login
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestLogin:
    def _login_session(self, user, tenant):
        return _make_session(_scalar(user), _scalar(tenant))

    @pytest_asyncio.fixture
    async def client_with_valid_user(self, app):
        from app.database.session import get_db

        user = _make_user()
        tenant = _make_tenant(user)
        session = self._login_session(user, tenant)
        app.dependency_overrides[get_db] = _db_override(session)
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            yield ac, user
        app.dependency_overrides.clear()

    async def test_login_success_returns_tokens(self, client_with_valid_user):
        ac, user = client_with_valid_user
        resp = await ac.post(
            "/auth/login",
            json={
                "email": user.email,
                "password": "SecurePass123",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert "access_token" in body
        assert "refresh_token" in body
        assert body["token_type"] == "bearer"
        assert isinstance(body["expires_in"], int) and body["expires_in"] > 0

    async def test_login_wrong_password_returns_403(self, app):
        from app.database.session import get_db

        user = _make_user()
        tenant = _make_tenant(user)
        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post(
                    "/auth/login",
                    json={
                        "email": user.email,
                        "password": "WrongPassword1",
                    },
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 403

    async def test_login_wrong_password_and_nonexistent_user_return_identical_body(self, app):
        """
        User enumeration protection: wrong-password and no-such-user MUST return
        the exact same HTTP status code AND response body.
        """
        from app.database.session import get_db

        user = _make_user()

        # Wrong password
        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(_make_tenant(user)))
        )
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            wrong_pwd = await ac.post(
                "/auth/login",
                json={
                    "email": user.email,
                    "password": "WrongPassword1",
                },
            )
        app.dependency_overrides.clear()

        # Nonexistent user
        app.dependency_overrides[get_db] = _db_override(_make_session(_scalar(None)))
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            no_user = await ac.post(
                "/auth/login",
                json={
                    "email": "ghost@nowhere.example",
                    "password": "WrongPassword1",
                },
            )
        app.dependency_overrides.clear()

        assert wrong_pwd.status_code == no_user.status_code == 403
        # Same error code and message — no information about account existence
        assert wrong_pwd.json()["error"]["code"] == no_user.json()["error"]["code"]
        assert wrong_pwd.json()["error"]["message"] == no_user.json()["error"]["message"]

    async def test_login_nonexistent_user_returns_403(self, app):
        from app.database.session import get_db

        app.dependency_overrides[get_db] = _db_override(_make_session(_scalar(None)))
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post(
                    "/auth/login",
                    json={
                        "email": "ghost@nowhere.example",
                        "password": "SecurePass123",
                    },
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 403

    async def test_login_inactive_user_returns_403(self, app):
        from app.database.session import get_db

        user = _make_user()
        user.is_active = False
        tenant = _make_tenant(user)
        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post(
                    "/auth/login",
                    json={
                        "email": user.email,
                        "password": "SecurePass123",
                    },
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 403

    async def test_login_inactive_tenant_returns_403(self, app):
        from app.database.session import get_db

        user = _make_user()
        tenant = _make_tenant(user)
        tenant.is_active = False
        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post(
                    "/auth/login",
                    json={
                        "email": user.email,
                        "password": "SecurePass123",
                    },
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 403

    async def test_login_access_token_carries_role(self, client_with_valid_user):
        from app.services.auth import decode_access_token

        ac, user = client_with_valid_user
        resp = await ac.post(
            "/auth/login",
            json={
                "email": user.email,
                "password": "SecurePass123",
            },
        )
        assert resp.status_code == 200
        payload = decode_access_token(resp.json()["access_token"])
        assert payload["role"] == user.role
        assert payload["sub"] == str(user.id)


# ---------------------------------------------------------------------------
# POST /auth/refresh
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRefresh:
    async def test_refresh_with_valid_token_returns_new_access_token(self, app):
        from app.database.session import get_db
        from app.services.auth import create_refresh_token

        user = _make_user("write")
        tenant = _make_tenant(user)
        refresh_token = create_refresh_token(user.id, user.tenant_id)

        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post("/auth/refresh", json={"refresh_token": refresh_token})
        finally:
            app.dependency_overrides.clear()

        assert resp.status_code == 200
        body = resp.json()
        assert "access_token" in body
        assert "refresh_token" not in body  # only access token reissued

    async def test_refresh_with_access_token_returns_401(self, app):
        from app.database.session import get_db
        from app.services.auth import create_access_token

        user = _make_user()
        access_token = create_access_token(user.id, user.tenant_id, "admin")
        app.dependency_overrides[get_db] = _db_override(_make_session())
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post("/auth/refresh", json={"refresh_token": access_token})
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 401

    async def test_refresh_with_garbage_returns_401(self, app):
        from app.database.session import get_db

        app.dependency_overrides[get_db] = _db_override(_make_session())
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.post("/auth/refresh", json={"refresh_token": "not.a.jwt"})
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 401


# ---------------------------------------------------------------------------
# GET /users/me
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestGetMe:
    async def test_me_requires_bearer_token(self, app):
        from app.database.session import get_db

        app.dependency_overrides[get_db] = _db_override(_make_session())
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get("/users/me")
        finally:
            app.dependency_overrides.clear()
        # HTTPBearer with auto_error=True returns 403 in Starlette
        assert resp.status_code in (401, 403)

    async def test_me_returns_own_profile(self, app):
        from app.database.session import get_db
        from app.services.auth import create_access_token

        user = _make_user()
        tenant = _make_tenant(user)
        token = create_access_token(user.id, user.tenant_id, "admin")

        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get(
                    "/users/me",
                    headers={"Authorization": f"Bearer {token}"},
                )
        finally:
            app.dependency_overrides.clear()

        assert resp.status_code == 200
        body = resp.json()
        assert body["email"] == user.email
        assert body["role"] == "admin"
        assert "hashed_password" not in body

    async def test_me_with_expired_token_returns_401(self, app, monkeypatch):
        from datetime import timedelta as real_td

        import app.services.auth as auth_mod
        from app.database.session import get_db
        from app.services.auth import create_access_token

        orig = real_td

        class ExpiredTD:
            def __new__(cls, **kwargs):
                return orig(seconds=-1)

        monkeypatch.setattr(auth_mod, "timedelta", ExpiredTD)
        token = create_access_token(uuid.uuid4(), uuid.uuid4(), "admin")

        app.dependency_overrides[get_db] = _db_override(_make_session())
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get("/users/me", headers={"Authorization": f"Bearer {token}"})
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 401

    async def test_me_with_tampered_token_returns_401(self, app):
        from app.database.session import get_db
        from app.services.auth import create_access_token

        token = create_access_token(uuid.uuid4(), uuid.uuid4(), "admin")
        tampered = token[:-6] + "XXXXXX"
        app.dependency_overrides[get_db] = _db_override(_make_session())
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get("/users/me", headers={"Authorization": f"Bearer {tampered}"})
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 401

    async def test_me_cross_tenant_token_blocked(self, app):
        """
        Token claims forged_tenant_id. DB returns no row for (user_id, forged_tenant).
        Must return 401, never 200.
        """
        from app.database.session import get_db
        from app.services.auth import create_access_token

        token = create_access_token(uuid.uuid4(), uuid.uuid4(), "admin")

        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(None))  # DB returns no matching user
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get("/users/me", headers={"Authorization": f"Bearer {token}"})
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 401

    async def test_me_inactive_user_returns_401_not_403(self, app):
        """
        Inactive user with a valid token must return 401 (auth failure),
        not 403 — otherwise status code reveals account existence and state.
        """
        from app.database.session import get_db
        from app.services.auth import create_access_token

        user = _make_user()
        user.is_active = False
        token = create_access_token(user.id, user.tenant_id, "admin")

        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user))  # DB returns inactive user
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get("/users/me", headers={"Authorization": f"Bearer {token}"})
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 401


# ---------------------------------------------------------------------------
# require_role dependency
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestRequireRole:
    async def test_read_only_user_blocked_from_write_route(self, app):
        """require_role("write") must reject a read_only user with 403."""
        from fastapi import APIRouter

        from app.api.dependencies.auth import require_role
        from app.database.session import get_db
        from app.services.auth import create_access_token

        user = _make_user("read_only")
        tenant = _make_tenant(user)
        token = create_access_token(user.id, user.tenant_id, "read_only")

        # Register a temporary route protected by require_role("write")
        test_router = APIRouter()

        @test_router.get("/_test/write-only")
        async def _write_only(u=__import__("fastapi").Depends(require_role("write"))):
            return {"ok": True}

        app.include_router(test_router)
        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get(
                    "/_test/write-only",
                    headers={"Authorization": f"Bearer {token}"},
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 403

    async def test_admin_user_passes_write_role_check(self, app):
        """require_role("write") must pass an admin user (admin > write)."""
        from fastapi import APIRouter

        from app.api.dependencies.auth import require_role
        from app.database.session import get_db
        from app.services.auth import create_access_token

        user = _make_user("admin")
        tenant = _make_tenant(user)
        token = create_access_token(user.id, user.tenant_id, "admin")

        test_router = APIRouter()

        @test_router.get("/_test/write-only-2")
        async def _write_only_2(u=__import__("fastapi").Depends(require_role("write"))):
            return {"ok": True}

        app.include_router(test_router)
        app.dependency_overrides[get_db] = _db_override(
            _make_session(_scalar(user), _scalar(tenant))
        )
        try:
            async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
                resp = await ac.get(
                    "/_test/write-only-2",
                    headers={"Authorization": f"Bearer {token}"},
                )
        finally:
            app.dependency_overrides.clear()
        assert resp.status_code == 200
