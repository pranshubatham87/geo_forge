from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field


class DeviceRegisterRequest(BaseModel):
    device_name: str = Field(..., min_length=1, max_length=255)
    device_type: str = Field(..., min_length=1, max_length=100)
    metadata: Optional[dict[str, Any]] = Field(None, alias="metadata")

    model_config = {"populate_by_name": True}


class DeviceResponse(BaseModel):
    device_id: uuid.UUID
    device_name: str
    device_type: str
    status: str
    created_at: datetime

    model_config = {"from_attributes": True}

    @classmethod
    def from_device(cls, device: Any) -> "DeviceResponse":
        return cls(
            device_id=device.id,
            device_name=device.device_name,
            device_type=device.device_type,
            status=device.status,
            created_at=device.created_at,
        )


class DeviceLocationResponse(BaseModel):
    """Latest accepted location for a device."""
    device_id: uuid.UUID
    latitude: float
    longitude: float
    speed: Optional[float]
    heading: Optional[float]
    event_timestamp: datetime
    received_at: datetime  # = ingested_at of the event


class TrajectoryPoint(BaseModel):
    event_id: uuid.UUID
    latitude: float
    longitude: float
    speed: Optional[float]
    heading: Optional[float]
    event_timestamp: datetime
    ingested_at: datetime


class TrajectoryResponse(BaseModel):
    items: list[TrajectoryPoint]
    next_cursor: Optional[str]
    device_id: uuid.UUID
