"""
Geofence management endpoints.

POST /v1/geofences                   — create a geofence (write role)
GET  /v1/geofences                   — list active geofences (read_only)
GET  /v1/geofences/{geofence_id}/events — paginated transition events (read_only)
"""
from __future__ import annotations

import uuid
from typing import List

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies.auth import get_current_user, require_role
from app.api.schemas.geofence import (
    GeofenceCreateRequest,
    GeofenceResponse,
    GeofenceTransitionListResponse,
)
from app.database.redis import get_redis
from app.database.session import get_db
from app.models.user import User
from app.services.geofence import create_geofence, get_geofence_events, list_geofences

router = APIRouter(prefix="/v1/geofences", tags=["geofences"])


@router.post(
    "",
    response_model=GeofenceResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(require_role("write"))],
)
async def create_geofence_endpoint(
    request: GeofenceCreateRequest,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    redis=Depends(get_redis),
) -> GeofenceResponse:
    return await create_geofence(request, current_user, db, redis)


@router.get(
    "",
    response_model=List[GeofenceResponse],
    dependencies=[Depends(require_role("read_only"))],
)
async def list_geofences_endpoint(
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> List[GeofenceResponse]:
    return await list_geofences(
        tenant_id=current_user.tenant_id, db=db, limit=limit, offset=offset
    )


@router.get(
    "/{geofence_id}/events",
    response_model=GeofenceTransitionListResponse,
    dependencies=[Depends(require_role("read_only"))],
)
async def get_geofence_events_endpoint(
    geofence_id: uuid.UUID,
    current_user: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
) -> GeofenceTransitionListResponse:
    result = await get_geofence_events(
        geofence_id=geofence_id,
        tenant_id=current_user.tenant_id,
        db=db,
        limit=limit,
        offset=offset,
    )
    if result is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Geofence not found.",
        )
    return result
