from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, Optional

from geoalchemy2 import Geometry
from sqlalchemy import BigInteger, DateTime, Float, ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, CreatedAtMixin, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from app.models.device import Device


class LocationEvent(UUIDPrimaryKeyMixin, CreatedAtMixin, Base):
    """
    Individual location event record.

    Deduplication key: event_id (unique constraint).
    Partitioning: not table-partitioned in Phase 1; consider range partitioning
    on event_timestamp when the table exceeds ~100M rows.

    Retention: LOCATION_EVENT_RETENTION_DAYS (default 90 days).
    """
    __tablename__ = "location_events"
    __table_args__ = (
        UniqueConstraint("event_id", name="uq_location_events_event_id"),
    )

    # Stable client-supplied deduplication key
    event_id: Mapped[uuid.UUID] = mapped_column(nullable=False, index=True)

    device_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("devices.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    # Spatial — SRID 4326 (WGS84 lat/lon degrees)
    # For async queries, use use_st_prefix=True when constructing spatial ops.
    point_geom: Mapped[Optional[Any]] = mapped_column(
        Geometry(geometry_type="POINT", srid=4326),
        nullable=True,  # set by worker after deserializing; NULL until processed
    )

    # Denormalized coordinates for queries that don't need PostGIS
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    speed: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    heading: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    # Timestamps
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    # ingested_at = created_at (inherited from CreatedAtMixin)
    processed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    # Event lifecycle state (RECEIVED, VALIDATED, DURABLY_ACCEPTED, PUBLISHED, PROCESSING, PROCESSED, DUPLICATE, LATE, TOO_LATE, FAILED)
    processing_state: Mapped[str] = mapped_column(
        String(30), nullable=False, default="DURABLY_ACCEPTED", index=True
    )

    # Kafka provenance — for investigation and replay
    kafka_partition: Mapped[Optional[int]] = mapped_column(Integer, nullable=True)
    kafka_offset: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)

    device: Mapped[Device] = relationship("Device", back_populates="location_events")

    def __repr__(self) -> str:
        return (
            f"<LocationEvent event_id={self.event_id} "
            f"device_id={self.device_id} state={self.processing_state!r}>"
        )


class LatestDeviceLocation(Base):
    """
    Single-row-per-device cache of the most recent accepted location.

    Maintained by the Geospatial Processing Worker via timestamp-guarded upsert:
        ON CONFLICT (device_id) DO UPDATE ... WHERE event_timestamp < EXCLUDED.event_timestamp

    PK is device_id — there is exactly one row per device.
    Retention: no expiry; row is updated in place.
    """
    __tablename__ = "latest_device_locations"

    device_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("devices.id", ondelete="CASCADE"),
        primary_key=True,
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    point_geom: Mapped[Optional[Any]] = mapped_column(
        Geometry(geometry_type="POINT", srid=4326),
        nullable=True,
    )
    latitude: Mapped[float] = mapped_column(Float, nullable=False)
    longitude: Mapped[float] = mapped_column(Float, nullable=False)
    speed: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    heading: Mapped[Optional[float]] = mapped_column(Float, nullable=True)

    latest_event_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("location_events.event_id", ondelete="RESTRICT"),
        nullable=False,
    )
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )

    device: Mapped[Device] = relationship("Device", back_populates="latest_location")

    def __repr__(self) -> str:
        return (
            f"<LatestDeviceLocation device_id={self.device_id} "
            f"lat={self.latitude} lon={self.longitude}>"
        )
