"""
Kafka message schemas — JSON serialization for the location-events topic.

All messages are UTF-8 JSON. The schema is documented here as the contract
between producers (API) and consumers (workers).

Coordinate convention: GeoJSON (longitude first, latitude second) is used
for PostGIS geometries. The raw event carries latitude/longitude fields
independently for clarity in the Kafka schema.

Privacy note: latitude/longitude values ARE present in Kafka messages because
consumers need them for processing. The structlog censor processor prevents
them from appearing in application logs.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime


def build_location_event_message(
    *,
    event_id: uuid.UUID,
    device_id: uuid.UUID,
    tenant_id: uuid.UUID,
    latitude: float,
    longitude: float,
    speed: float | None,
    heading: float | None,
    event_timestamp: datetime,
    ingested_at: datetime,
    processing_state: str,
) -> str:
    """
    Serialise a location event to a JSON string for the location-events topic.

    Returns a UTF-8 JSON string.

    The partition key is device_id (passed separately to the producer as `key`),
    guaranteeing that all events from the same device land on the same Kafka
    partition and are delivered in production order.
    """
    payload = {
        "schema_version": 1,
        "event_id": str(event_id),
        "device_id": str(device_id),
        "tenant_id": str(tenant_id),
        "latitude": latitude,
        "longitude": longitude,
        "speed": speed,
        "heading": heading,
        "event_timestamp": event_timestamp.isoformat(),
        "ingested_at": ingested_at.isoformat(),
        "processing_state": processing_state,
    }
    return json.dumps(payload, separators=(",", ":"))


def parse_location_event_message(raw: str | bytes) -> dict:
    """
    Deserialise a location event message from JSON.

    Raises ValueError if the message is not valid JSON or missing required fields.
    """
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in Kafka message: {exc}") from exc

    required = {
        "event_id",
        "device_id",
        "tenant_id",
        "latitude",
        "longitude",
        "event_timestamp",
        "ingested_at",
        "processing_state",
    }
    missing = required - set(data.keys())
    if missing:
        raise ValueError(f"Kafka message missing required fields: {missing}")
    return data


# ── Geofence-events ───────────────────────────────────────────────────────────


def build_geofence_event_message(
    *,
    event_id: uuid.UUID,
    device_id: uuid.UUID,
    tenant_id: uuid.UUID,
    latitude: float,
    longitude: float,
    speed: float | None,
    heading: float | None,
    event_timestamp: datetime,
    processing_state: str,
) -> str:
    """
    Build a geofence-events topic message.

    Published by the Geospatial Processing Worker after a location event has been
    processed (point_geom set, latest_device_locations upserted). The Geofence
    Processing Worker consumes these to evaluate containment.
    """
    payload = {
        "schema_version": 1,
        "event_id": str(event_id),
        "device_id": str(device_id),
        "tenant_id": str(tenant_id),
        "latitude": latitude,
        "longitude": longitude,
        "speed": speed,
        "heading": heading,
        "event_timestamp": event_timestamp.isoformat(),
        "processing_state": processing_state,
    }
    return json.dumps(payload, separators=(",", ":"))


def parse_geofence_event_message(raw: str | bytes) -> dict:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in geofence-events message: {exc}") from exc

    required = {
        "event_id",
        "device_id",
        "tenant_id",
        "latitude",
        "longitude",
        "event_timestamp",
        "processing_state",
    }
    missing = required - set(data.keys())
    if missing:
        raise ValueError(f"geofence-events message missing required fields: {missing}")
    return data


# ── Analytics-events ──────────────────────────────────────────────────────────


def parse_analytics_event_message(raw: str | bytes) -> dict:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Invalid JSON in analytics-events message: {exc}") from exc

    required = {
        "event_id",
        "device_id",
        "tenant_id",
        "latitude",
        "longitude",
        "event_timestamp",
        "processing_state",
    }
    missing = required - set(data.keys())
    if missing:
        raise ValueError(f"analytics-events message missing required fields: {missing}")
    return data


def build_analytics_event_message(
    *,
    event_id: uuid.UUID,
    device_id: uuid.UUID,
    tenant_id: uuid.UUID,
    latitude: float,
    longitude: float,
    speed: float | None,
    heading: float | None,
    event_timestamp: datetime,
    processing_state: str,
) -> str:
    """Build an analytics-events topic message for downstream aggregation workers."""
    payload = {
        "schema_version": 1,
        "event_id": str(event_id),
        "device_id": str(device_id),
        "tenant_id": str(tenant_id),
        "latitude": latitude,
        "longitude": longitude,
        "speed": speed,
        "heading": heading,
        "event_timestamp": event_timestamp.isoformat(),
        "processing_state": processing_state,
    }
    return json.dumps(payload, separators=(",", ":"))


# ── WebSocket notifications ───────────────────────────────────────────────────


def build_ws_notification_message(
    *,
    notification_type: str,
    tenant_id: uuid.UUID,
    device_id: uuid.UUID,
    geofence_id: uuid.UUID,
    transition_type: str,
    event_timestamp: datetime,
    triggering_event_id: uuid.UUID,
) -> str:
    """Build a ws-notifications topic message for real-time WebSocket delivery."""
    payload = {
        "schema_version": 1,
        "notification_type": notification_type,
        "tenant_id": str(tenant_id),
        "device_id": str(device_id),
        "geofence_id": str(geofence_id),
        "transition_type": transition_type,
        "event_timestamp": event_timestamp.isoformat(),
        "triggering_event_id": str(triggering_event_id),
    }
    return json.dumps(payload, separators=(",", ":"))
