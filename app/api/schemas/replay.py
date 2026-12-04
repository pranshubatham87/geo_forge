"""Pydantic schemas for replay job API endpoints."""

from __future__ import annotations

from datetime import datetime, timedelta
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

_MAX_REPLAY_RANGE_DAYS = 30


class ReplayJobCreateRequest(BaseModel):
    source_start: datetime = Field(
        ..., description="Start of the event range to replay (inclusive)."
    )
    source_end: datetime = Field(..., description="End of the event range to replay (exclusive).")
    stream_id: str = Field("default", min_length=1, max_length=100)

    @model_validator(mode="after")
    def validate_range(self) -> ReplayJobCreateRequest:
        if self.source_end <= self.source_start:
            raise ValueError("source_end must be after source_start")
        if (self.source_end - self.source_start) > timedelta(days=_MAX_REPLAY_RANGE_DAYS):
            raise ValueError(
                f"Replay range cannot exceed {_MAX_REPLAY_RANGE_DAYS} days. "
                f"Requested: {(self.source_end - self.source_start).days} days."
            )
        return self


class ReplayJobResponse(BaseModel):
    id: UUID
    tenant_id: UUID
    created_by: UUID
    stream_id: str
    source_start: datetime
    source_end: datetime
    status: str
    events_processed: int
    events_total: int | None
    error_message: str | None
    started_at: datetime | None
    completed_at: datetime | None
    last_checkpoint_at: datetime | None
    created_at: datetime

    model_config = {"from_attributes": True}


class ReplayJobListResponse(BaseModel):
    items: list[ReplayJobResponse]
    total: int
    limit: int
    offset: int
