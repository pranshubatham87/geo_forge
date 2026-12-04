"""
WebSocket endpoint.

GET /v1/ws?token=<JWT>

Clients authenticate by passing their JWT as the `token` query parameter
(HTTP headers are not reliably available during the WebSocket handshake in
all browser environments).

Security:
- tenant_id is extracted from the validated JWT claims only — never from
  client-supplied query parameters.
- Invalid or expired tokens cause an immediate close with code 4001.
- Cross-tenant data isolation is enforced in ConnectionManager.broadcast_to_tenant.
"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, WebSocket, WebSocketDisconnect

from app.services.auth import InvalidTokenError, TokenExpiredError, decode_access_token
from app.websocket.manager import ConnectionManager, get_ws_manager

router = APIRouter(prefix="/v1", tags=["websocket"])

_WS_CLOSE_UNAUTHORIZED = 4001


@router.websocket("/ws")
async def websocket_endpoint(
    websocket: WebSocket,
    token: str = Query(..., description="JWT access token for authentication."),
    manager: ConnectionManager = Depends(get_ws_manager),
) -> None:
    """
    Authenticated WebSocket connection endpoint.

    After successful authentication the client receives real-time geofence
    transition notifications for their tenant.

    Close codes:
      4001 — Invalid or expired token.
      1000 — Normal closure.
    """
    # Validate JWT before accepting the connection
    try:
        claims = decode_access_token(token)
    except (InvalidTokenError, TokenExpiredError):
        await websocket.close(code=_WS_CLOSE_UNAUTHORIZED)
        return

    tenant_id: str = claims.get("tenant_id", "")
    if not tenant_id:
        await websocket.close(code=_WS_CLOSE_UNAUTHORIZED)
        return

    await manager.connect(websocket, tenant_id)
    try:
        while True:
            # Keep the connection alive; ignore client messages
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        await manager.disconnect(websocket, tenant_id)
