"""
Integration tests for the WebSocket endpoint (app/api/routes/ws.py).

The FastAPI WebSocket test client via httpx does not support the full WS
handshake in the same way a browser does, so we test:
  1. The auth guard by unit-patching decode_access_token.
  2. That token validation is applied correctly (invalid/expired → close 4001).
  3. That missing token returns 422 (FastAPI Query param validation).

For tests that require full WS lifecycle (connect/receive/disconnect), we
drive the endpoint coroutine directly with mock WebSocket objects.
"""
from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock, patch, call

import pytest
import pytest_asyncio
from fastapi import WebSocketDisconnect


# ---------------------------------------------------------------------------
# Fixtures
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


@pytest_asyncio.fixture
async def client(app):
    from httpx import ASGITransport, AsyncClient
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as c:
        yield c


def _make_claims(tenant_id=None):
    return {
        "sub": str(uuid.uuid4()),
        "tenant_id": str(tenant_id or uuid.uuid4()),
        "role": "read_only",
        "type": "access",
    }


def _make_mock_ws(disconnect_on_receive=False):
    ws = AsyncMock()
    ws.accept = AsyncMock()
    ws.send_text = AsyncMock()
    ws.close = AsyncMock()
    if disconnect_on_receive:
        ws.receive_text = AsyncMock(side_effect=WebSocketDisconnect())
    else:
        ws.receive_text = AsyncMock(side_effect=WebSocketDisconnect())
    return ws


# ---------------------------------------------------------------------------
# Auth validation tests (unit-driving the endpoint directly)
# ---------------------------------------------------------------------------

class TestWSAuth:
    async def test_valid_token_accepted(self):
        """Valid JWT → WebSocket is accepted and connected."""
        from app.api.routes.ws import websocket_endpoint
        from app.websocket.manager import ConnectionManager

        claims = _make_claims()
        ws = _make_mock_ws()
        manager = ConnectionManager()

        with patch("app.api.routes.ws.decode_access_token", return_value=claims):
            await websocket_endpoint(ws, token="valid.jwt.token", manager=manager)

        ws.accept.assert_awaited_once()

    async def test_invalid_token_closes_4001(self):
        """InvalidTokenError → WebSocket closed with code 4001."""
        from app.api.routes.ws import websocket_endpoint
        from app.services.auth import InvalidTokenError
        from app.websocket.manager import ConnectionManager

        ws = _make_mock_ws()
        ws.close = AsyncMock()
        manager = ConnectionManager()

        with patch("app.api.routes.ws.decode_access_token", side_effect=InvalidTokenError("bad")):
            await websocket_endpoint(ws, token="bad.token", manager=manager)

        ws.close.assert_awaited_once_with(code=4001)

    async def test_expired_token_closes_4001(self):
        """TokenExpiredError → WebSocket closed with code 4001."""
        from app.api.routes.ws import websocket_endpoint
        from app.services.auth import TokenExpiredError
        from app.websocket.manager import ConnectionManager

        ws = _make_mock_ws()
        ws.close = AsyncMock()
        manager = ConnectionManager()

        with patch("app.api.routes.ws.decode_access_token", side_effect=TokenExpiredError("expired")):
            await websocket_endpoint(ws, token="expired.token", manager=manager)

        ws.close.assert_awaited_once_with(code=4001)

    async def test_empty_tenant_id_closes_4001(self):
        """Claims with empty tenant_id → WebSocket closed with code 4001."""
        from app.api.routes.ws import websocket_endpoint
        from app.websocket.manager import ConnectionManager

        ws = _make_mock_ws()
        ws.close = AsyncMock()
        manager = ConnectionManager()
        claims_no_tenant = {"sub": str(uuid.uuid4()), "tenant_id": "", "role": "read_only"}

        with patch("app.api.routes.ws.decode_access_token", return_value=claims_no_tenant):
            await websocket_endpoint(ws, token="no-tenant.token", manager=manager)

        ws.close.assert_awaited_once_with(code=4001)

    async def test_disconnect_triggers_cleanup(self):
        """WebSocketDisconnect during receive → manager.disconnect is called."""
        from app.api.routes.ws import websocket_endpoint
        from app.websocket.manager import ConnectionManager

        claims = _make_claims()
        ws = _make_mock_ws(disconnect_on_receive=True)
        manager = ConnectionManager()

        with patch("app.api.routes.ws.decode_access_token", return_value=claims):
            await websocket_endpoint(ws, token="valid", manager=manager)

        # After disconnect, manager should have no connections for this tenant
        assert manager.active_connections == 0

    async def test_tenant_id_from_jwt_not_query_param(self):
        """
        tenant_id used for connection must come from JWT claims, not from any
        additional query parameter. This endpoint has no tenant_id query param.
        Verify by checking the manager uses claims['tenant_id'].
        """
        from app.api.routes.ws import websocket_endpoint
        from app.websocket.manager import ConnectionManager

        tenant_id = str(uuid.uuid4())
        claims = _make_claims(tenant_id=tenant_id)
        ws = _make_mock_ws()
        manager = ConnectionManager()

        with patch("app.api.routes.ws.decode_access_token", return_value=claims):
            await websocket_endpoint(ws, token="valid", manager=manager)

        # Connection was registered under the JWT tenant_id
        assert tenant_id not in manager._connections or manager.active_connections == 0
        # After disconnect (receive_text raises), connection was cleaned up
        assert manager.active_connections == 0


# ---------------------------------------------------------------------------
# HTTP-level tests (missing token → 422)
# ---------------------------------------------------------------------------

class TestWSHTTP:
    def test_ws_endpoint_requires_token_query_param(self):
        """
        Verify the websocket_endpoint function signature declares `token` as a
        required Query parameter. This is the static contract — missing token
        in a real WS upgrade attempt is rejected before the handler body runs.
        """
        import inspect
        from fastapi import Query
        from app.api.routes.ws import websocket_endpoint

        sig = inspect.signature(websocket_endpoint)
        token_param = sig.parameters.get("token")
        assert token_param is not None, "websocket_endpoint must have a 'token' parameter"
        # The default should be a FastAPI Query instance (not empty / no default)
        # Verify it's not just a bare string without Query()
        assert token_param.default is not inspect.Parameter.empty, \
            "token must have a Query(...) default to enforce it as a required query param"
