"""
Geofence CRUD service.

Security invariants:
  - Every query that returns tenant-scoped data includes WHERE tenant_id = :tenant_id.
  - Cache is invalidated (DEL) on any write operation so stale geofences are never
    used by the geofence worker.
  - Raw coordinates are never written to logs.
"""
from __future__ import annotations

import json
import uuid
from typing import Any, List

from geoalchemy2.shape import from_shape, to_shape
from shapely.geometry import mapping, shape
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.geofence import (
    GeofenceCreateRequest,
    GeofenceResponse,
    GeofenceTransitionEventResponse,
    GeofenceTransitionListResponse,
)
from app.core.logging import get_logger
from app.models.geofence import Geofence, GeofenceTransitionEvent
from app.models.user import User

logger = get_logger(__name__)

def _cache_key(tenant_id: uuid.UUID) -> str:
    return f"geofences:{tenant_id}"


async def create_geofence(
    request: GeofenceCreateRequest,
    current_user: User,
    db: AsyncSession,
    redis,
) -> GeofenceResponse:
    """
    Create a new geofence polygon for the current tenant.

    Invalidates the Redis geofence cache for this tenant after a successful commit
    so the geofence worker picks up the new geofence on its next cache miss.
    """
    tenant_id = current_user.tenant_id
    geojson_dict = request.geometry.model_dump()
    shapely_polygon = shape(geojson_dict)

    # Build PostGIS geometry from Shapely
    postgis_geom = from_shape(shapely_polygon, srid=4326)

    vertex_count = len(request.geometry.coordinates[0])
    area_sq_meters = float(shapely_polygon.area)  # degrees² proxy; PostGIS area in production

    geofence = Geofence(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        created_by=current_user.id,
        name=request.name,
        polygon_geom=postgis_geom,
        vertex_count=vertex_count,
        area_sq_meters=area_sq_meters,
        is_active=True,
    )

    db.add(geofence)
    await db.commit()
    await db.refresh(geofence)

    # Invalidate cache so the worker fetches fresh data on next message
    try:
        await redis.delete(_cache_key(tenant_id))
    except Exception as exc:
        logger.warning("geofence_cache_invalidate_failed", error=str(exc))

    logger.info(
        "geofence_created",
        geofence_id=str(geofence.id),
        tenant_id=str(tenant_id),
        name=request.name,
    )

    return _to_response(geofence, geojson_dict)


async def list_geofences(
    tenant_id: uuid.UUID,
    db: AsyncSession,
    *,
    limit: int = 50,
    offset: int = 0,
) -> List[GeofenceResponse]:
    """List active geofences for the tenant. Always filters by tenant_id."""
    result = await db.execute(
        select(Geofence)
        .where(Geofence.tenant_id == tenant_id)
        .where(Geofence.is_active.is_(True))
        .order_by(Geofence.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    geofences = result.scalars().all()
    return [_to_response(gf) for gf in geofences]


async def get_geofence_events(
    geofence_id: uuid.UUID,
    tenant_id: uuid.UUID,
    db: AsyncSession,
    *,
    limit: int = 50,
    offset: int = 0,
) -> GeofenceTransitionListResponse:
    """
    Return paginated geofence transition events for a specific geofence.

    Security: filters by both geofence_id AND tenant_id.
    """
    # Verify geofence belongs to tenant
    gf_result = await db.execute(
        select(Geofence.id)
        .where(Geofence.id == geofence_id)
        .where(Geofence.tenant_id == tenant_id)
    )
    if gf_result.scalar_one_or_none() is None:
        return None  # caller converts to 404

    # Total count
    count_result = await db.execute(
        select(func.count(GeofenceTransitionEvent.id))
        .where(GeofenceTransitionEvent.geofence_id == geofence_id)
        .where(GeofenceTransitionEvent.tenant_id == tenant_id)
    )
    total = count_result.scalar_one()

    # Paginated rows
    rows_result = await db.execute(
        select(GeofenceTransitionEvent)
        .where(GeofenceTransitionEvent.geofence_id == geofence_id)
        .where(GeofenceTransitionEvent.tenant_id == tenant_id)
        .order_by(GeofenceTransitionEvent.event_timestamp.desc())
        .limit(limit)
        .offset(offset)
    )
    events = rows_result.scalars().all()

    items = [
        GeofenceTransitionEventResponse(
            id=e.id,
            device_id=e.device_id,
            geofence_id=e.geofence_id,
            tenant_id=e.tenant_id,
            transition_type=e.transition_type,
            event_timestamp=e.event_timestamp,
            created_at=e.created_at,
        )
        for e in events
    ]

    return GeofenceTransitionListResponse(
        items=items,
        total=total,
        limit=limit,
        offset=offset,
    )


def _to_response(geofence: Geofence, geojson_override: dict | None = None) -> GeofenceResponse:
    """
    Convert a Geofence ORM object to a GeofenceResponse.

    When geojson_override is not supplied (e.g. list_geofences), the polygon
    is converted from the GeoAlchemy2 WKBElement to a GeoJSON dict via Shapely.
    """
    if geojson_override is not None:
        geometry = geojson_override
    else:
        try:
            geometry = dict(mapping(to_shape(geofence.polygon_geom)))
        except Exception:
            geometry = {}
    return GeofenceResponse(
        id=geofence.id,
        tenant_id=geofence.tenant_id,
        name=geofence.name,
        geometry=geometry,
        vertex_count=geofence.vertex_count,
        area_sq_meters=geofence.area_sq_meters,
        is_active=geofence.is_active,
        created_at=geofence.created_at,
        updated_at=geofence.updated_at,
    )
