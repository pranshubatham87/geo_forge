"""
Geofence API schemas — GeoJSON polygon input/output validation.

Polygon rules (enforced at the Pydantic layer, before any DB call):
  - Coordinates must be [[lon, lat], ...] pairs (GeoJSON convention).
  - Each coordinate pair: lon in [-180, 180], lat in [-90, 90].
  - Ring must be closed: first coordinate == last coordinate.
  - Minimum 4 coordinate pairs (3 unique vertices + closing = smallest valid triangle).
  - Maximum 1000 coordinate pairs (practical cap to prevent huge polygons).
"""
from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, List, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class PolygonGeometry(BaseModel):
    """GeoJSON Polygon geometry with ring validation."""

    type: str = Field(..., pattern=r"^Polygon$")
    coordinates: List[List[List[float]]]

    @field_validator("coordinates")
    @classmethod
    def validate_polygon_coordinates(
        cls, v: List[List[List[float]]]
    ) -> List[List[List[float]]]:
        if not v or len(v) == 0:
            raise ValueError("Polygon must have at least one ring.")

        ring = v[0]  # exterior ring only; we reject polygons with holes

        if len(v) > 1:
            raise ValueError("Polygons with holes are not supported.")

        if len(ring) < 4:
            raise ValueError(
                "Polygon ring must have at least 4 coordinate pairs "
                "(3 unique vertices + closing point)."
            )

        if len(ring) > 1000:
            raise ValueError("Polygon ring must not exceed 1000 coordinate pairs.")

        for idx, coord in enumerate(ring):
            if len(coord) < 2:
                raise ValueError(
                    f"Coordinate at index {idx} must have at least 2 values [lon, lat]."
                )
            lon, lat = coord[0], coord[1]
            if not (-180.0 <= lon <= 180.0):
                raise ValueError(
                    f"Longitude {lon} at index {idx} is out of WGS84 bounds [-180, 180]."
                )
            if not (-90.0 <= lat <= 90.0):
                raise ValueError(
                    f"Latitude {lat} at index {idx} is out of WGS84 bounds [-90, 90]."
                )

        # Closed ring: first coord == last coord
        if ring[0] != ring[-1]:
            raise ValueError(
                "Polygon ring must be closed: first and last coordinate pairs must be equal."
            )

        return v


class GeofenceCreateRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    geometry: PolygonGeometry


class GeofenceResponse(BaseModel):
    id: uuid.UUID
    tenant_id: uuid.UUID
    name: str
    geometry: Any  # GeoJSON dict as stored/returned
    vertex_count: int
    area_sq_meters: float
    is_active: bool
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class GeofenceTransitionEventResponse(BaseModel):
    id: uuid.UUID
    device_id: uuid.UUID
    geofence_id: uuid.UUID
    tenant_id: uuid.UUID
    transition_type: str
    event_timestamp: datetime
    created_at: datetime

    model_config = {"from_attributes": True}


class GeofenceTransitionListResponse(BaseModel):
    items: List[GeofenceTransitionEventResponse]
    total: int
    limit: int
    offset: int
