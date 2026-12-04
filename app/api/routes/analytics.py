"""
Analytics API routes.

GET /v1/analytics/heatmap         — H3 geographical density grid
GET /v1/analytics/traffic         — movement statistics for a bounding box + time range
GET /v1/analytics/processing-lag  — event-time vs processing-time lag percentiles

All endpoints require at least read_only role.
All endpoints scope results to the authenticated user's tenant_id.
"""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies.auth import require_role
from app.api.schemas.analytics import (
    BoundingBox,
    HeatmapResponse,
    ProcessingLagResponse,
    TrafficResponse,
)
from app.database.session import get_db
from app.models.user import User
from app.services.analytics import get_heatmap, get_processing_lag, get_traffic

router = APIRouter(prefix="/v1/analytics", tags=["analytics"])

_read_only = require_role("read_only")


@router.get(
    "/heatmap",
    response_model=HeatmapResponse,
    summary="Geographical density heatmap",
    description=(
        "Returns H3 hexagonal cells with event density for the requested time range. "
        "Data is sourced from pre-computed spatial aggregations maintained by the analytics worker. "
        "Results are scoped to the authenticated tenant."
    ),
)
async def heatmap_endpoint(
    start_time: Annotated[datetime, Query(description="Start of interval (ISO-8601 with tz).")],
    end_time: Annotated[datetime, Query(description="End of interval (ISO-8601 with tz).")],
    resolution: Annotated[
        int, Query(ge=0, le=15, description="H3 resolution (0=coarsest, 15=finest; default 7).")
    ] = 7,
    limit: Annotated[int, Query(ge=1, le=10000, description="Max H3 cells to return.")] = 1000,
    current_user: User = Depends(_read_only),
    db: AsyncSession = Depends(get_db),
) -> HeatmapResponse:
    return await get_heatmap(
        tenant_id=current_user.tenant_id,
        start_time=start_time,
        end_time=end_time,
        db=db,
        resolution=resolution,
        limit=limit,
    )


@router.get(
    "/traffic",
    response_model=TrafficResponse,
    summary="Movement statistics for a bounding box",
    description=(
        "Returns movement statistics (event count, unique devices, speed metrics) "
        "for all processed events within the given bounding box and time range. "
        "Queries location_events directly for exact device counts. "
        "Results are scoped to the authenticated tenant."
    ),
)
async def traffic_endpoint(
    start_time: Annotated[datetime, Query(description="Start of interval (ISO-8601 with tz).")],
    end_time: Annotated[datetime, Query(description="End of interval (ISO-8601 with tz).")],
    min_lat: Annotated[float, Query(ge=-90.0, le=90.0, description="Bounding box south latitude.")],
    max_lat: Annotated[float, Query(ge=-90.0, le=90.0, description="Bounding box north latitude.")],
    min_lon: Annotated[
        float, Query(ge=-180.0, le=180.0, description="Bounding box west longitude.")
    ],
    max_lon: Annotated[
        float, Query(ge=-180.0, le=180.0, description="Bounding box east longitude.")
    ],
    current_user: User = Depends(_read_only),
    db: AsyncSession = Depends(get_db),
) -> TrafficResponse:
    bbox = BoundingBox(min_lat=min_lat, max_lat=max_lat, min_lon=min_lon, max_lon=max_lon)
    return await get_traffic(
        tenant_id=current_user.tenant_id,
        bbox=bbox,
        start_time=start_time,
        end_time=end_time,
        db=db,
    )


@router.get(
    "/processing-lag",
    response_model=ProcessingLagResponse,
    summary="Processing-lag statistics",
    description=(
        "Returns p50/p95/p99 processing-lag statistics. "
        "Lag is defined as processed_at − event_timestamp (seconds). "
        "Only events with processing_state='PROCESSED' are included. "
        "Results are scoped to the authenticated tenant."
    ),
)
async def processing_lag_endpoint(
    start_time: Annotated[datetime, Query(description="Start of interval (ISO-8601 with tz).")],
    end_time: Annotated[datetime, Query(description="End of interval (ISO-8601 with tz).")],
    current_user: User = Depends(_read_only),
    db: AsyncSession = Depends(get_db),
) -> ProcessingLagResponse:
    return await get_processing_lag(
        tenant_id=current_user.tenant_id,
        start_time=start_time,
        end_time=end_time,
        db=db,
    )
