"""
Pydantic schemas for WebSocket API.
"""

from __future__ import annotations

from pydantic import BaseModel


class WSAuthMessage(BaseModel):
    token: str  # JWT access token


class WSNotification(BaseModel):
    notification_type: str
    tenant_id: str
    device_id: str
    geofence_id: str
    transition_type: str
    event_timestamp: str
    triggering_event_id: str
