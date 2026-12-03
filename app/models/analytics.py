from __future__ import annotations

import uuid
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    Boolean, DateTime, Float, ForeignKey, Integer, String, UniqueConstraint
)
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, CreatedAtMixin, UUIDPrimaryKeyMixin


class SpatialAggregation(UUIDPrimaryKeyMixin, CreatedAtMixin, Base):
    """
    Pre-aggregated spatial density data, bucketed by H3 cell and time window.

    Unique key: (tenant_id, h3_cell_id, h3_resolution, window_start, window_end)
    — supports UPSERT from the Analytics worker.

    Deduplication: each aggregation row tracks event counts. The worker uses
    ON CONFLICT ... DO UPDATE with incremental counters, guarded by event_id
    tracking at the event level to prevent double-counting.

    Retention: AGGREGATION_RETENTION_DAYS (default 365 days).
    """
    __tablename__ = "spatial_aggregations"
    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "h3_cell_id", "h3_resolution", "window_start", "window_end",
            name="uq_spatial_aggregation_window",
        ),
    )

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    h3_cell_id: Mapped[str] = mapped_column(String(20), nullable=False, index=True)
    h3_resolution: Mapped[int] = mapped_column(Integer, nullable=False)
    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    window_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )

    device_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    event_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    avg_speed: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    # created_at = first computed_at (from CreatedAtMixin)
    computed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    is_finalized: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

    def __repr__(self) -> str:
        return (
            f"<SpatialAggregation h3={self.h3_cell_id} "
            f"window={self.window_start}–{self.window_end} events={self.event_count}>"
        )


class ProcessingWindow(UUIDPrimaryKeyMixin, CreatedAtMixin, Base):
    """
    Tracks the lifecycle of a time-based processing window.

    Used by the Analytics worker to manage watermark advancement and
    window finalization. One row per (tenant, window_type, window_start, window_end).

    Statuses: OPEN, CANDIDATE (watermark passed), FINALIZED, LATE_EVENTS_ACCEPTED.
    """
    __tablename__ = "processing_windows"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    window_type: Mapped[str] = mapped_column(String(50), nullable=False)
    window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    window_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    status: Mapped[str] = mapped_column(
        String(30), nullable=False, default="OPEN", index=True
    )
    watermark_time: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    late_event_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    finalized_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    def __repr__(self) -> str:
        return (
            f"<ProcessingWindow type={self.window_type!r} "
            f"window={self.window_start}–{self.window_end} status={self.status!r}>"
        )
