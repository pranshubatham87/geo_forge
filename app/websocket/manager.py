"""
WebSocket ConnectionManager.

Maintains a per-tenant registry of active WebSocket connections.

Security invariant: broadcast_to_tenant is always scoped to a single tenant_id.
Data from tenant A is never sent to connections belonging to tenant B.

Slow/disconnected clients are removed silently during broadcast so they never
block delivery to healthy clients.
"""
from __future__ import annotations

import asyncio
from typing import Optional

from fastapi import WebSocket, WebSocketDisconnect

from app.core.logging import get_logger

logger = get_logger(__name__)

_manager: Optional["ConnectionManager"] = None


class ConnectionManager:
    """Thread-safe (asyncio-safe) registry of tenant WebSocket connections."""

    def __init__(self) -> None:
        self._connections: dict[str, set[WebSocket]] = {}
        self._lock = asyncio.Lock()

    async def connect(self, websocket: WebSocket, tenant_id: str) -> None:
        """Accept the WebSocket and register it under tenant_id."""
        await websocket.accept()
        async with self._lock:
            if tenant_id not in self._connections:
                self._connections[tenant_id] = set()
            self._connections[tenant_id].add(websocket)
        logger.info(
            "ws_client_connected",
            tenant_id=tenant_id,
            active=self.active_connections,
        )

    async def disconnect(self, websocket: WebSocket, tenant_id: str) -> None:
        """Remove a WebSocket from the registry."""
        async with self._lock:
            conns = self._connections.get(tenant_id)
            if conns:
                conns.discard(websocket)
                if not conns:
                    del self._connections[tenant_id]
        logger.info(
            "ws_client_disconnected",
            tenant_id=tenant_id,
            active=self.active_connections,
        )

    async def broadcast_to_tenant(self, tenant_id: str, message: str) -> int:
        """
        Send message to all WebSocket connections for tenant_id.

        Removes clients that have disconnected or errored during send.
        Returns the number of clients that received the message.
        """
        async with self._lock:
            targets = set(self._connections.get(tenant_id, set()))

        delivered = 0
        dead: list[WebSocket] = []

        for ws in targets:
            try:
                await ws.send_text(message)
                delivered += 1
            except (WebSocketDisconnect, RuntimeError):
                dead.append(ws)

        # Clean up dead connections
        if dead:
            async with self._lock:
                conns = self._connections.get(tenant_id)
                if conns:
                    for ws in dead:
                        conns.discard(ws)
                    if not conns:
                        del self._connections[tenant_id]

        return delivered

    @property
    def active_connections(self) -> int:
        """Total active connections across all tenants."""
        return sum(len(s) for s in self._connections.values())


def init_ws_manager() -> ConnectionManager:
    """Create and store the module-level ConnectionManager singleton."""
    global _manager
    _manager = ConnectionManager()
    return _manager


def get_ws_manager() -> ConnectionManager:
    """Return the singleton ConnectionManager. Raises if not initialized."""
    if _manager is None:
        raise RuntimeError(
            "WebSocket manager has not been initialized. "
            "Ensure init_ws_manager() is called in the app lifespan."
        )
    return _manager
