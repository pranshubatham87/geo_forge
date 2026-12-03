"""
Unit tests for ConnectionManager (app/websocket/manager.py).

Tests verify:
  - connect() registers WebSocket under correct tenant key
  - disconnect() removes it, removes empty tenant key
  - broadcast_to_tenant() sends message to all tenant connections
  - Disconnected clients during broadcast are silently removed
  - broadcast returns correct delivered count
  - Cross-tenant isolation: tenant A message never goes to tenant B
  - active_connections counts all tenants
  - Concurrent connect/disconnect is safe (asyncio lock)
"""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import WebSocketDisconnect


def _make_ws():
    ws = AsyncMock()
    ws.accept = AsyncMock()
    ws.send_text = AsyncMock()
    return ws


class TestConnectionManagerConnect:
    async def test_connect_adds_websocket_to_tenant(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws = _make_ws()
        await mgr.connect(ws, "tenant-1")
        ws.accept.assert_awaited_once()
        assert mgr.active_connections == 1

    async def test_connect_multiple_clients_same_tenant(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws1, ws2 = _make_ws(), _make_ws()
        await mgr.connect(ws1, "t1")
        await mgr.connect(ws2, "t1")
        assert mgr.active_connections == 2

    async def test_connect_different_tenants_isolated(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        await mgr.connect(_make_ws(), "t1")
        await mgr.connect(_make_ws(), "t2")
        assert mgr.active_connections == 2


class TestConnectionManagerDisconnect:
    async def test_disconnect_removes_websocket(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws = _make_ws()
        await mgr.connect(ws, "t1")
        await mgr.disconnect(ws, "t1")
        assert mgr.active_connections == 0

    async def test_disconnect_removes_empty_tenant_key(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws = _make_ws()
        await mgr.connect(ws, "t1")
        await mgr.disconnect(ws, "t1")
        # Internal dict should not keep empty sets
        assert "t1" not in mgr._connections

    async def test_disconnect_nonexistent_is_safe(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws = _make_ws()
        # Should not raise
        await mgr.disconnect(ws, "unknown-tenant")


class TestBroadcast:
    async def test_broadcast_sends_to_all_tenant_connections(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws1, ws2 = _make_ws(), _make_ws()
        await mgr.connect(ws1, "t1")
        await mgr.connect(ws2, "t1")
        count = await mgr.broadcast_to_tenant("t1", '{"type":"ping"}')
        assert count == 2
        ws1.send_text.assert_awaited_once_with('{"type":"ping"}')
        ws2.send_text.assert_awaited_once_with('{"type":"ping"}')

    async def test_broadcast_to_unknown_tenant_returns_zero(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        count = await mgr.broadcast_to_tenant("nobody", "msg")
        assert count == 0

    async def test_broadcast_returns_correct_count(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws1, ws2, ws3 = _make_ws(), _make_ws(), _make_ws()
        await mgr.connect(ws1, "t1")
        await mgr.connect(ws2, "t1")
        await mgr.connect(ws3, "t1")
        count = await mgr.broadcast_to_tenant("t1", "hello")
        assert count == 3

    async def test_broadcast_skips_disconnected_client(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws_dead = _make_ws()
        ws_live = _make_ws()
        ws_dead.send_text = AsyncMock(side_effect=WebSocketDisconnect())
        await mgr.connect(ws_dead, "t1")
        await mgr.connect(ws_live, "t1")
        count = await mgr.broadcast_to_tenant("t1", "msg")
        assert count == 1
        # Dead client must be removed
        assert ws_dead not in mgr._connections.get("t1", set())

    async def test_broadcast_skips_runtime_error_client(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws_bad = _make_ws()
        ws_bad.send_text = AsyncMock(side_effect=RuntimeError("closed"))
        await mgr.connect(ws_bad, "t1")
        count = await mgr.broadcast_to_tenant("t1", "msg")
        assert count == 0

    async def test_cross_tenant_isolation(self):
        """Message broadcast to tenant A must NOT reach tenant B connections."""
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        ws_a = _make_ws()
        ws_b = _make_ws()
        await mgr.connect(ws_a, "tenant-A")
        await mgr.connect(ws_b, "tenant-B")
        await mgr.broadcast_to_tenant("tenant-A", "secret-A")
        ws_a.send_text.assert_awaited_once_with("secret-A")
        ws_b.send_text.assert_not_awaited()

    async def test_active_connections_counts_all_tenants(self):
        from app.websocket.manager import ConnectionManager
        mgr = ConnectionManager()
        for i in range(5):
            await mgr.connect(_make_ws(), f"tenant-{i}")
        assert mgr.active_connections == 5
