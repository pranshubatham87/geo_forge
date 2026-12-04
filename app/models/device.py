from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

from sqlalchemy import JSON, ForeignKey, String
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin, UUIDPrimaryKeyMixin

if TYPE_CHECKING:
    from app.models.location_event import LatestDeviceLocation, LocationEvent
    from app.models.tenant import Tenant
    from app.models.user import User


class Device(UUIDPrimaryKeyMixin, TimestampMixin, Base):
    __tablename__ = "devices"

    tenant_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tenants.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    registered_by: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
    )
    device_name: Mapped[str] = mapped_column(String(255), nullable=False)
    device_type: Mapped[str] = mapped_column(String(100), nullable=False)
    # metadata is a reserved attribute name in SQLAlchemy; use device_metadata
    device_metadata: Mapped[dict | None] = mapped_column(JSON, nullable=True)
    status: Mapped[str] = mapped_column(String(50), nullable=False, default="active")

    tenant: Mapped[Tenant] = relationship("Tenant", back_populates="devices")
    registrar: Mapped[User] = relationship("User", foreign_keys=[registered_by])
    location_events: Mapped[list[LocationEvent]] = relationship(
        "LocationEvent", back_populates="device"
    )
    latest_location: Mapped[LatestDeviceLocation | None] = relationship(
        "LatestDeviceLocation", back_populates="device", uselist=False
    )

    def __repr__(self) -> str:
        return f"<Device id={self.id} name={self.device_name!r} status={self.status!r}>"
