"""
Pydantic schemas for the analytics API endpoints.

Three endpoints:
  GET /v1/analytics/heatmap     — H3 geographical density grid
  GET /v1/analytics/traffic     — movement statistics for a bounding box + time range
  GET /v1/analytics/processing-lag — event-time vs processing-time lag percentiles
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field, model_validator

# ── Shared query params ────────────────────────────────────────────────────────


class TimeRangeParams(BaseModel):
    """Common time-range parameters validated as a logical interval."""

    start_time: datetime = Field(
        ..., description="Start of the query interval (inclusive, ISO-8601 with timezone)."
    )
    end_time: datetime = Field(
        ..., description="End of the query interval (exclusive, ISO-8601 with timezone)."
    )

    @model_validator(mode="after")
    def validate_range(self) -> TimeRangeParams:
        if self.end_time <= self.start_time:
            raise ValueError("end_time must be after start_time")
        return self


# ── Heatmap ───────────────────────────────────────────────────────────────────


class HeatmapCell(BaseModel):
    """A single H3 hexagonal cell with aggregated density data."""

    h3_cell_id: str = Field(..., description="H3 cell index string.")
    h3_resolution: int = Field(..., ge=0, le=15)
    event_count: int = Field(
        ..., ge=0, description="Total events in this cell for the queried interval."
    )
    device_count: int = Field(
        ...,
        ge=0,
        description="Approximate unique-device count (approximated by event count increments).",
    )
    avg_speed: float | None = Field(
        None,
        description="Average speed (m/s or device native unit) in this cell; null if unavailable.",
    )


class HeatmapResponse(BaseModel):
    """Heatmap response: a list of H3 cells with density data."""

    resolution: int = Field(..., ge=0, le=15)
    start_time: datetime
    end_time: datetime
    cell_count: int = Field(..., ge=0)
    cells: list[HeatmapCell]


# ── Traffic ───────────────────────────────────────────────────────────────────


class BoundingBox(BaseModel):
    """WGS84 bounding box."""

    min_lat: float = Field(..., ge=-90.0, le=90.0)
    max_lat: float = Field(..., ge=-90.0, le=90.0)
    min_lon: float = Field(..., ge=-180.0, le=180.0)
    max_lon: float = Field(..., ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_bbox(self) -> BoundingBox:
        if self.max_lat <= self.min_lat:
            raise ValueError("max_lat must be greater than min_lat")
        if self.max_lon <= self.min_lon:
            raise ValueError("max_lon must be greater than min_lon")
        return self


class TrafficResponse(BaseModel):
    """Movement statistics for a bounding box and time range."""

    start_time: datetime
    end_time: datetime
    bounding_box: BoundingBox
    total_events: int = Field(..., ge=0)
    unique_devices: int = Field(..., ge=0)
    avg_speed: float | None = Field(
        None, description="Average speed across all events in the bbox."
    )
    max_speed: float | None = Field(None, description="Maximum speed observed.")
    earliest_event: datetime | None = None
    latest_event: datetime | None = None


# ── Processing lag ────────────────────────────────────────────────────────────


class ProcessingLagResponse(BaseModel):
    """
    Processing lag statistics.

    Lag = processed_at − event_timestamp (seconds).
    Only events with processing_state='PROCESSED' and a non-null processed_at are included.
    """

    start_time: datetime
    end_time: datetime
    event_count: int = Field(..., ge=0, description="Number of processed events in the interval.")
    p50_seconds: float | None = Field(None, description="Median processing lag in seconds.")
    p95_seconds: float | None = Field(
        None, description="95th-percentile processing lag in seconds."
    )
    p99_seconds: float | None = Field(
        None, description="99th-percentile processing lag in seconds."
    )
    avg_seconds: float | None = Field(None, description="Mean processing lag in seconds.")
    max_seconds: float | None = Field(None, description="Maximum processing lag in seconds.")
