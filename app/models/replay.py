from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import DateTime, Float, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, CreatedAtMixin, UUIDPrimaryKeyMixin


class ReplayJob(UUIDPrimaryKeyMixin, CreatedAtMixin, Base):
    """
    Tracks a historical replay request.

    Idempotency: a client may re-submit a replay for the same stream and time range.
    The API deduplicates by (tenant_id, stream_id, source_start, source_end).

    Statuses: PENDING, RUNNING, COMPLETED, FAILED, INTERRUPTED.
    INTERRUPTED: the worker died and was detected by the stuck-job detector.
    The client must re-trigger; the worker resumes from last_checkpoint_event_id.

    Retention: REPLAY_JOB_RETENTION_DAYS (default 30 days) after completion.
    """
    __tablename__ = "replay_jobs"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    created_by: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
    )
    stream_id: Mapped[str] = mapped_column(String(100), nullable=False, default="default")
    source_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    source_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    status: Mapped[str] = mapped_column(
        String(30), nullable=False, default="PENDING", index=True
    )
    events_processed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_total: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(String(1000), nullable=True)
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # Updated every REPLAY_CHECKPOINT_INTERVAL events (default 100)
    last_checkpoint_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    last_checkpoint_event_id: Mapped[Optional[uuid.UUID]] = mapped_column(
        # References location_events.event_id (not PK); no FK to avoid heavy locks
        nullable=True,
    )

    aggregations: Mapped[list[ReplaySpatialAggregation]] = relationship(
        "ReplaySpatialAggregation", back_populates="job"
    )

    def __repr__(self) -> str:
        return (
            f"<ReplayJob id={self.id} stream={self.stream_id!r} "
            f"status={self.status!r} processed={self.events_processed}>"
        )


class ReplaySpatialAggregation(UUIDPrimaryKeyMixin, CreatedAtMixin, Base):
    """
    Spatial aggregation output scoped to a replay job.

    NEVER merged into the live spatial_aggregations table.
    Retained for REPLAY_JOB_RETENTION_DAYS after job completion, then purged.
    """
    __tablename__ = "replay_spatial_aggregations"

    job_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("replay_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    h3_cell_id: Mapped[str] = mapped_column(String(20), nullable=False)
    h3_resolution: Mapped[int] = mapped_column(Integer, nullable=False)
    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    window_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    device_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    avg_speed: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    job: Mapped[ReplayJob] = relationship("ReplayJob", back_populates="aggregations")

    def __repr__(self) -> str:
        return (
            f"<ReplaySpatialAggregation job={self.job_id} "
            f"h3={self.h3_cell_id} events={self.event_count}>"
        )
