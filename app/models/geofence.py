from __future__ import annotations

import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any

from geoalchemy2 import Geometry
from sqlalchemy import Boolean, DateTime, Float, ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, CreatedAtMixin, TimestampMixin, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from app.models.tenant import Tenant
    from app.models.user import User


class Geofence(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    """
    Polygon geofence boundary owned by a tenant.

    Geometry: POLYGON, SRID 4326.
    Validation: performed at API layer (ST_IsValid, vertex count, area checks).
    """

    __tablename__ = "geofences"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    created_by: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    polygon_geom: Mapped[Any] = mapped_column(
        Geometry(geometry_type="POLYGON", srid=4326),
        nullable=False,
    )
    vertex_count: Mapped[int] = mapped_column(Integer, nullable=False)
    area_sq_meters: Mapped[float] = mapped_column(Float, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

    tenant: Mapped[Tenant] = relationship("Tenant", back_populates="geofences")
    creator: Mapped[User] = relationship("User", foreign_keys=[created_by])

    def __repr__(self) -> str:
        return f"<Geofence id={self.id} name={self.name!r} active={self.is_active}>"


class DeviceGeofenceState(Base):
    """
    Current inside/outside state for a (device, geofence) pair.

    PK: (device_id, geofence_id) — composite, unique per pair.
    Written by: Geofence Processing Worker via SELECT FOR UPDATE + atomic transaction.

    Rows are created when a device's location is first evaluated against a geofence.
    Initial state: is_inside is determined by the first event's position.
    """

    __tablename__ = "device_geofence_states"
    __table_args__ = (
        UniqueConstraint(
            "device_id",
            "geofence_id",
            name="uq_device_geofence_state_pair",
        ),
    )

    device_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("devices.id", ondelete="CASCADE"),
        primary_key=True,
    )
    geofence_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("geofences.id", ondelete="CASCADE"),
        primary_key=True,
    )
    is_inside: Mapped[bool] = mapped_column(Boolean, nullable=False)
    last_event_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("location_events.event_id", ondelete="SET NULL"),
        nullable=True,
    )
    last_transition_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)

    def __repr__(self) -> str:
        return (
            f"<DeviceGeofenceState device={self.device_id} "
            f"geofence={self.geofence_id} inside={self.is_inside}>"
        )


class GeofenceTransitionEvent(UUIDPrimaryKeyMixin, CreatedAtMixin, Base):
    """
    Immutable record of a device crossing a geofence boundary.

    Idempotency: unique constraint on (device_id, geofence_id, triggering_event_id)
    ensures a Kafka redelivery cannot create a duplicate transition record.

    Transition types: ENTER, EXIT.
    """

    __tablename__ = "geofence_transition_events"
    __table_args__ = (
        UniqueConstraint(
            "device_id",
            "geofence_id",
            "triggering_event_id",
            name="uq_geofence_transition_per_event",
        ),
    )

    device_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("devices.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    geofence_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("geofences.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    # ENTER or EXIT
    transition_type: Mapped[str] = mapped_column(String(10), nullable=False)

    position_geom: Mapped[Any] = mapped_column(
        Geometry(geometry_type="POINT", srid=4326),
        nullable=False,
    )

    # The location_events.event_id that triggered this transition
    triggering_event_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("location_events.event_id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    # created_at = detected_at (inherited from CreatedAtMixin)

    def __repr__(self) -> str:
        return (
            f"<GeofenceTransitionEvent device={self.device_id} "
            f"geofence={self.geofence_id} type={self.transition_type!r}>"
        )
