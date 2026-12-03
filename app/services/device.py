"""
Device service — register devices and query location/trajectory.

Security invariant:
  - Device ownership is ALWAYS verified against the caller's tenant_id.
  - Never trust a device_id from the client as proof of ownership.
  - All DB queries include WHERE tenant_id = :tenant_id.
"""
from __future__ import annotations

import base64
import uuid
from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.device import (
    DeviceLocationResponse,
    DeviceRegisterRequest,
    DeviceResponse,
    TrajectoryPoint,
    TrajectoryResponse,
)
from app.core.exceptions import DeviceNotFoundError, NotFoundError
from app.core.logging import get_logger
from app.models.device import Device
from app.models.location_event import LatestDeviceLocation, LocationEvent
from app.models.user import User

logger = get_logger(__name__)

_MAX_TRAJECTORY_LIMIT = 1000
_DEFAULT_TRAJECTORY_LIMIT = 100


async def register_device(
    request: DeviceRegisterRequest,
    current_user: User,
    db: AsyncSession,
) -> DeviceResponse:
    """
    Register a new device under the caller's tenant.

    The device is owned by the tenant of the registering user.
    registered_by is set to the user's ID for audit purposes.
    """
    device = Device(
        id=uuid.uuid4(),
        tenant_id=current_user.tenant_id,
        registered_by=current_user.id,
        device_name=request.device_name,
        device_type=request.device_type,
        device_metadata=request.metadata,
        status="active",
    )
    db.add(device)
    await db.commit()
    await db.refresh(device)

    logger.info(
        "device_registered",
        device_id=str(device.id),
        tenant_id=str(current_user.tenant_id),
    )
    return DeviceResponse.from_device(device)


async def get_device_location(
    device_id: uuid.UUID,
    tenant_id: uuid.UUID,
    db: AsyncSession,
) -> DeviceLocationResponse:
    """
    Return the latest accepted location for a device.

    Enforces tenant isolation: the LatestDeviceLocation row is only returned
    if its tenant_id matches the caller's tenant.
    """
    result = await db.execute(
        select(LatestDeviceLocation)
        .where(LatestDeviceLocation.device_id == device_id)
        .where(LatestDeviceLocation.tenant_id == tenant_id)
    )
    loc: Optional[LatestDeviceLocation] = result.scalar_one_or_none()

    if loc is None:
        # Could be: device doesn't exist, belongs to another tenant, or no events yet.
        # Distinguish "no location yet" from "device not found".
        device_result = await db.execute(
            select(Device)
            .where(Device.id == device_id)
            .where(Device.tenant_id == tenant_id)
        )
        device = device_result.scalar_one_or_none()
        if device is None:
            raise DeviceNotFoundError(f"Device {device_id} not found.")
        raise NotFoundError(
            f"No location data available for device {device_id} yet."
        )

    return DeviceLocationResponse(
        device_id=loc.device_id,
        latitude=loc.latitude,
        longitude=loc.longitude,
        speed=loc.speed,
        heading=loc.heading,
        event_timestamp=loc.event_timestamp,
        received_at=loc.updated_at,
    )


async def get_device_trajectory(
    device_id: uuid.UUID,
    tenant_id: uuid.UUID,
    db: AsyncSession,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
    limit: int = _DEFAULT_TRAJECTORY_LIMIT,
    cursor: Optional[str] = None,
) -> TrajectoryResponse:
    """
    Return historical movement for a device in reverse-chronological order.

    Pagination: cursor encodes the last seen event_timestamp + event_id to
    allow stable pagination even as new events are ingested.

    Cursor encoding: base64(ISO-timestamp|UUID)
    """
    limit = min(limit, _MAX_TRAJECTORY_LIMIT)

    # Verify device belongs to this tenant
    device_result = await db.execute(
        select(Device)
        .where(Device.id == device_id)
        .where(Device.tenant_id == tenant_id)
    )
    if device_result.scalar_one_or_none() is None:
        raise DeviceNotFoundError(f"Device {device_id} not found.")

    query = (
        select(LocationEvent)
        .where(LocationEvent.device_id == device_id)
        .where(LocationEvent.tenant_id == tenant_id)
        .where(LocationEvent.processing_state.in_(
            ["DURABLY_ACCEPTED", "PUBLISHED", "PROCESSING", "PROCESSED", "LATE"]
        ))
    )

    if start_time:
        query = query.where(LocationEvent.event_timestamp >= start_time)
    if end_time:
        query = query.where(LocationEvent.event_timestamp <= end_time)

    # Apply cursor
    if cursor:
        try:
            decoded = base64.urlsafe_b64decode(cursor.encode()).decode()
            cursor_ts_str, cursor_id_str = decoded.split("|", 1)
            cursor_ts = datetime.fromisoformat(cursor_ts_str)
            cursor_id = uuid.UUID(cursor_id_str)
            query = query.where(
                (LocationEvent.event_timestamp < cursor_ts)
                | (
                    (LocationEvent.event_timestamp == cursor_ts)
                    & (LocationEvent.id < cursor_id)
                )
            )
        except Exception:
            pass  # Invalid cursor — ignore, return from beginning

    query = query.order_by(
        LocationEvent.event_timestamp.desc(),
        LocationEvent.id.desc(),
    ).limit(limit + 1)

    result = await db.execute(query)
    events = list(result.scalars().all())

    next_cursor: Optional[str] = None
    if len(events) > limit:
        events = events[:limit]
        last = events[-1]
        raw = f"{last.event_timestamp.isoformat()}|{last.id}"
        next_cursor = base64.urlsafe_b64encode(raw.encode()).decode()

    return TrajectoryResponse(
        device_id=device_id,
        items=[
            TrajectoryPoint(
                event_id=e.event_id,
                latitude=e.latitude,
                longitude=e.longitude,
                speed=e.speed,
                heading=e.heading,
                event_timestamp=e.event_timestamp,
                ingested_at=e.created_at,
            )
            for e in events
        ],
        next_cursor=next_cursor,
    )
