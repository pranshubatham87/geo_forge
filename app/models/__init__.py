# Import all models here so Alembic autogenerate can discover them.
from app.models.base import Base
from app.models.tenant import Tenant
from app.models.user import User
from app.models.device import Device
from app.models.location_event import LocationEvent, LatestDeviceLocation
from app.models.geofence import Geofence, DeviceGeofenceState, GeofenceTransitionEvent
from app.models.analytics import SpatialAggregation, ProcessingWindow
from app.models.replay import ReplayJob, ReplaySpatialAggregation
from app.models.audit import AuditLog

__all__ = [
    "Base",
    "Tenant",
    "User",
    "Device",
    "LocationEvent",
    "LatestDeviceLocation",
    "Geofence",
    "DeviceGeofenceState",
    "GeofenceTransitionEvent",
    "SpatialAggregation",
    "ProcessingWindow",
    "ReplayJob",
    "ReplaySpatialAggregation",
    "AuditLog",
]
