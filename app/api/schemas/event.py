"""
Event ingestion API schemas.

Coordinate convention:
  latitude:  -90.0  to  90.0   (degrees north)
  longitude: -180.0 to 180.0   (degrees east)

This matches PostGIS SRID 4326 (WGS84) and standard GPS conventions.
GeoJSON uses (longitude, latitude) ordering for Point geometries — the worker
reorders them when constructing the PostGIS POINT.

Event timestamp rules:
  - Must not be in the future (allow 30s clock skew tolerance).
  - Events older than MAX_LATENESS_SECONDS (default 300s) are rejected (TOO_LATE).
  - Events between ALLOWED_LATENESS_SECONDS and MAX_LATENESS_SECONDS are accepted
    but marked LATE — they may not update analytical windows.

Speed: 0–600 km/h (reasonable for delivery vehicles; satellites can be faster but
       the system is scoped to ground vehicles).
Heading: 0–360 degrees (0=North, clockwise). Values outside this range are rejected.
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator, model_validator


class LocationEventSchema(BaseModel):
    """A single location event from a device."""
    event_id: uuid.UUID
    device_id: uuid.UUID
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)
    speed: Optional[float] = Field(None, ge=0.0, le=600.0)
    heading: Optional[float] = Field(None, ge=0.0, le=360.0)
    event_timestamp: datetime

    @field_validator("event_timestamp")
    @classmethod
    def timestamp_has_timezone(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            raise ValueError("event_timestamp must include timezone information (use UTC).")
        return v

    @field_validator("event_timestamp")
    @classmethod
    def timestamp_not_in_future(cls, v: datetime) -> datetime:
        from datetime import timedelta
        from app.core.config import get_settings
        now = datetime.now(tz=timezone.utc)
        # Allow 30 seconds of clock skew
        if v > now + timedelta(seconds=30):
            raise ValueError(
                f"event_timestamp is in the future: {v.isoformat()}. "
                "Check device clock synchronisation."
            )
        return v


class BatchIngestRequest(BaseModel):
    events: list[LocationEventSchema] = Field(
        ...,
        min_length=1,
    )

    @model_validator(mode="after")
    def check_batch_size(self) -> "BatchIngestRequest":
        from app.core.config import get_settings
        limit = get_settings().MAX_BATCH_SIZE
        if len(self.events) > limit:
            raise ValueError(
                f"Batch size {len(self.events)} exceeds the maximum of {limit}."
            )
        return self


# Individual event result within a batch response
class EventIngestResult(BaseModel):
    event_id: uuid.UUID
    status: Literal["accepted", "duplicate", "rejected", "too_late"]
    reason: Optional[str] = None  # only set for rejected/too_late


class BatchIngestResponse(BaseModel):
    batch_id: uuid.UUID
    accepted: int
    rejected: int
    duplicate: int
    late: int        # accepted but marked late
    too_late: int    # rejected due to exceeding max lateness
    status: Literal["accepted", "partial", "rejected"]
    results: list[EventIngestResult]
