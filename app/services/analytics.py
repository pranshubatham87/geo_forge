"""
Analytics query service.

Three query functions:
  get_heatmap     — queries spatial_aggregations (pre-computed by AnalyticsWorker)
  get_traffic     — queries location_events directly (accurate spatial + temporal filter)
  get_processing_lag — queries location_events for lag percentiles

Security invariants:
  - All queries include WHERE tenant_id = :tenant_id.
  - Raw coordinates are never written to logs.
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import List, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.analytics import (
    BoundingBox,
    HeatmapCell,
    HeatmapResponse,
    ProcessingLagResponse,
    TrafficResponse,
)
from app.core.logging import get_logger

logger = get_logger(__name__)

_DEFAULT_HEATMAP_RESOLUTION = 7
_DEFAULT_HEATMAP_LIMIT = 10_000  # max cells returned per request


async def get_heatmap(
    tenant_id: uuid.UUID,
    start_time: datetime,
    end_time: datetime,
    db: AsyncSession,
    *,
    resolution: int = _DEFAULT_HEATMAP_RESOLUTION,
    limit: int = _DEFAULT_HEATMAP_LIMIT,
) -> HeatmapResponse:
    """
    Return H3 cells with aggregated event density for the requested time range.

    Queries spatial_aggregations pre-computed by AnalyticsWorker.
    Cells are ordered by event_count descending (hottest cells first).
    """
    result = await db.execute(
        text(
            """
            SELECT
                h3_cell_id,
                h3_resolution,
                SUM(event_count)  AS total_events,
                SUM(device_count) AS total_devices,
                AVG(avg_speed)    AS avg_speed
            FROM spatial_aggregations
            WHERE tenant_id    = :tenant_id
              AND h3_resolution = :resolution
              AND window_start >= :start_time
              AND window_end   <= :end_time
            GROUP BY h3_cell_id, h3_resolution
            ORDER BY total_events DESC
            LIMIT :limit
            """
        ),
        {
            "tenant_id": tenant_id,
            "resolution": resolution,
            "start_time": start_time,
            "end_time": end_time,
            "limit": limit,
        },
    )
    rows = result.fetchall()

    cells: List[HeatmapCell] = [
        HeatmapCell(
            h3_cell_id=row.h3_cell_id,
            h3_resolution=row.h3_resolution,
            event_count=int(row.total_events),
            device_count=int(row.total_devices),
            avg_speed=float(row.avg_speed) if row.avg_speed is not None else None,
        )
        for row in rows
    ]

    logger.info(
        "analytics_heatmap_queried",
        tenant_id=str(tenant_id),
        resolution=resolution,
        cell_count=len(cells),
    )

    return HeatmapResponse(
        resolution=resolution,
        start_time=start_time,
        end_time=end_time,
        cell_count=len(cells),
        cells=cells,
    )


async def get_traffic(
    tenant_id: uuid.UUID,
    bbox: BoundingBox,
    start_time: datetime,
    end_time: datetime,
    db: AsyncSession,
) -> TrafficResponse:
    """
    Return movement statistics for events inside a bounding box and time range.

    Queries location_events directly for exact device counts and spatial accuracy.
    Uses ST_MakeEnvelope for the bounding-box filter (EPSG:4326).
    Only includes events with processing_state = 'PROCESSED' and a non-null point_geom.
    """
    result = await db.execute(
        text(
            """
            SELECT
                COUNT(*)                   AS total_events,
                COUNT(DISTINCT device_id)  AS unique_devices,
                AVG(speed)                 AS avg_speed,
                MAX(speed)                 AS max_speed,
                MIN(event_timestamp)       AS earliest_event,
                MAX(event_timestamp)       AS latest_event
            FROM location_events
            WHERE tenant_id       = :tenant_id
              AND processing_state = 'PROCESSED'
              AND point_geom IS NOT NULL
              AND event_timestamp >= :start_time
              AND event_timestamp <  :end_time
              AND point_geom && ST_MakeEnvelope(:min_lon, :min_lat, :max_lon, :max_lat, 4326)
            """
        ),
        {
            "tenant_id": tenant_id,
            "start_time": start_time,
            "end_time": end_time,
            "min_lon": bbox.min_lon,
            "min_lat": bbox.min_lat,
            "max_lon": bbox.max_lon,
            "max_lat": bbox.max_lat,
        },
    )
    row = result.fetchone()

    total_events = int(row.total_events) if row and row.total_events else 0
    unique_devices = int(row.unique_devices) if row and row.unique_devices else 0

    logger.info(
        "analytics_traffic_queried",
        tenant_id=str(tenant_id),
        total_events=total_events,
        unique_devices=unique_devices,
    )

    return TrafficResponse(
        start_time=start_time,
        end_time=end_time,
        bounding_box=bbox,
        total_events=total_events,
        unique_devices=unique_devices,
        avg_speed=float(row.avg_speed) if row and row.avg_speed is not None else None,
        max_speed=float(row.max_speed) if row and row.max_speed is not None else None,
        earliest_event=row.earliest_event if row else None,
        latest_event=row.latest_event if row else None,
    )


async def get_processing_lag(
    tenant_id: uuid.UUID,
    start_time: datetime,
    end_time: datetime,
    db: AsyncSession,
) -> ProcessingLagResponse:
    """
    Return processing-lag statistics for events in the time range.

    Lag = EXTRACT(EPOCH FROM (processed_at − event_timestamp)) seconds.
    Only events with processing_state='PROCESSED' and processed_at IS NOT NULL.
    Uses PostgreSQL's PERCENTILE_CONT aggregate for exact percentiles.

    Analytics must be reproducible: results computed directly from location_events.
    """
    result = await db.execute(
        text(
            """
            SELECT
                COUNT(*) AS event_count,
                PERCENTILE_CONT(0.50) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (processed_at - event_timestamp))
                ) AS p50,
                PERCENTILE_CONT(0.95) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (processed_at - event_timestamp))
                ) AS p95,
                PERCENTILE_CONT(0.99) WITHIN GROUP (
                    ORDER BY EXTRACT(EPOCH FROM (processed_at - event_timestamp))
                ) AS p99,
                AVG(EXTRACT(EPOCH FROM (processed_at - event_timestamp))) AS avg_lag,
                MAX(EXTRACT(EPOCH FROM (processed_at - event_timestamp))) AS max_lag
            FROM location_events
            WHERE tenant_id       = :tenant_id
              AND processing_state = 'PROCESSED'
              AND processed_at    IS NOT NULL
              AND event_timestamp >= :start_time
              AND event_timestamp <  :end_time
            """
        ),
        {
            "tenant_id": tenant_id,
            "start_time": start_time,
            "end_time": end_time,
        },
    )
    row = result.fetchone()

    event_count = int(row.event_count) if row and row.event_count else 0

    logger.info(
        "analytics_lag_queried",
        tenant_id=str(tenant_id),
        event_count=event_count,
    )

    return ProcessingLagResponse(
        start_time=start_time,
        end_time=end_time,
        event_count=event_count,
        p50_seconds=float(row.p50) if row and row.p50 is not None else None,
        p95_seconds=float(row.p95) if row and row.p95 is not None else None,
        p99_seconds=float(row.p99) if row and row.p99 is not None else None,
        avg_seconds=float(row.avg_lag) if row and row.avg_lag is not None else None,
        max_seconds=float(row.max_lag) if row and row.max_lag is not None else None,
    )
