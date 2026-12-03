"""
Device management endpoints.

POST   /v1/devices                         — register a new device (write role required)
GET    /v1/devices/{device_id}/location    — latest accepted location (read_only)
GET    /v1/devices/{device_id}/trajectory  — historical trajectory with cursor pagination (read_only)
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies.auth import get_current_user, require_role
from app.api.schemas.device import (
    DeviceLocationResponse,
    DeviceRegisterRequest,
    DeviceResponse,
    TrajectoryResponse,
)
from app.database.session import get_db
from app.models.user import User
from app.services.device import (
    get_device_location,
    get_device_trajectory,
    register_device,
)

router = APIRouter(prefix="/v1/devices", tags=["devices"])


@router.post(
    "",
    response_model=DeviceResponse,
    status_code=201,
    dependencies=[Depends(require_role("write"))],
    summary="Register a new device",
)
async def register_device_endpoint(
    request: DeviceRegisterRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> DeviceResponse:
    return await register_device(request=request, current_user=current_user, db=db)


@router.get(
    "/{device_id}/location",
    response_model=DeviceLocationResponse,
    status_code=200,
    dependencies=[Depends(require_role("read_only"))],
    summary="Get the latest location for a device",
)
async def get_location_endpoint(
    device_id: uuid.UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> DeviceLocationResponse:
    return await get_device_location(
        device_id=device_id,
        tenant_id=current_user.tenant_id,
        db=db,
    )


@router.get(
    "/{device_id}/trajectory",
    response_model=TrajectoryResponse,
    status_code=200,
    dependencies=[Depends(require_role("read_only"))],
    summary="Get historical trajectory for a device",
)
async def get_trajectory_endpoint(
    device_id: uuid.UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    start_time: Optional[datetime] = Query(None, description="Earliest event_timestamp (ISO 8601 with TZ)"),
    end_time: Optional[datetime] = Query(None, description="Latest event_timestamp (ISO 8601 with TZ)"),
    limit: int = Query(100, ge=1, le=1000, description="Maximum number of points to return"),
    cursor: Optional[str] = Query(None, description="Pagination cursor from previous response"),
) -> TrajectoryResponse:
    return await get_device_trajectory(
        device_id=device_id,
        tenant_id=current_user.tenant_id,
        db=db,
        start_time=start_time,
        end_time=end_time,
        limit=limit,
        cursor=cursor,
    )
