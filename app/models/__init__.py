# Import all models here so Alembic autogenerate can discover them.
from app.models.analytics import ProcessingWindow, SpatialAggregation
from app.models.audit import AuditLog
from app.models.base import Base
from app.models.device import Device
from app.models.geofence import DeviceGeofenceState, Geofence, GeofenceTransitionEvent
from app.models.location_event import LatestDeviceLocation, LocationEvent
from app.models.replay import ReplayJob, ReplaySpatialAggregation
from app.models.tenant import Tenant
from app.models.user import User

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
