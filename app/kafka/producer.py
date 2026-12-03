"""
Kafka producer — aiokafka-based async producer.

Design decisions:
  - Single module-level AIOKafkaProducer singleton, lazy-initialised in the app lifespan.
  - Partition key = device_id bytes → all events from one device land on the same partition,
    guaranteeing per-device ordering within a topic.
  - acks="all" (default in aiokafka) → leader + all ISRs must acknowledge before the
    produce() call returns. This is the durable-acceptance boundary.
  - enable_idempotence=True → at-most-once delivery at the producer level (Kafka ensures
    no duplicate messages from this producer on retries).
  - get_kafka_producer() FastAPI dependency — overridable in tests.

Failure modes:
  - Producer not initialised → RuntimeError (startup gate failed).
  - Kafka unreachable → KafkaError propagates to caller; event is NOT marked accepted.
  - Partial batch failure → each event's produce() is awaited individually; a failure on
    one event does not prevent other events from being produced.
"""
from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import NamedTuple, Optional

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from app.core.logging import get_logger

logger = get_logger(__name__)

# Topic names — referenced from both producer and consumers.
TOPIC_LOCATION_EVENTS = "location-events"
TOPIC_GEOFENCE_EVENTS = "geofence-events"
TOPIC_ANALYTICS_EVENTS = "analytics-events"
TOPIC_WS_NOTIFICATIONS = "ws-notifications"
TOPIC_REPLAY_EVENTS = "replay-events"
TOPIC_DEAD_LETTER = "dead-letter-events"

_producer: Optional[AIOKafkaProducer] = None


class DeliveryResult(NamedTuple):
    topic: str
    partition: int
    offset: int


async def init_kafka_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    """
    Create and start the AIOKafkaProducer.
    Called once from the app lifespan.

    acks='all'  — durable; all in-sync replicas must acknowledge.
    enable_idempotence=True — prevents duplicate messages on retries.
    compression_type='lz4' — reduces network + storage cost with minimal CPU overhead.
    """
    global _producer
    _producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        compression_type="gzip",
        # Serialise values as UTF-8 JSON bytes; keys as raw bytes.
        value_serializer=lambda v: v if isinstance(v, bytes) else v.encode("utf-8"),
        key_serializer=lambda k: k if k is None or isinstance(k, bytes) else k.encode("utf-8"),
    )
    await _producer.start()
    logger.info("kafka_producer_initialized", bootstrap_servers=bootstrap_servers)
    return _producer


async def close_kafka_producer() -> None:
    """Flush outstanding messages and close the producer. Called from lifespan teardown."""
    global _producer
    if _producer is not None:
        await _producer.stop()
        logger.info("kafka_producer_closed")
        _producer = None


async def get_kafka_producer() -> AsyncGenerator[AIOKafkaProducer, None]:
    """
    FastAPI dependency that yields the Kafka producer.

    Raises RuntimeError if called before init_kafka_producer().
    Callers should handle KafkaError for produce failures.
    """
    if _producer is None:
        raise RuntimeError(
            "Kafka producer has not been initialized. "
            "Ensure init_kafka_producer() is called in the app lifespan."
        )
    yield _producer


def get_producer_instance() -> AIOKafkaProducer:
    """Return the producer singleton for use outside FastAPI (e.g., Kafka workers)."""
    if _producer is None:
        raise RuntimeError(
            "Kafka producer has not been initialized. "
            "Ensure init_kafka_producer() is called in the app lifespan."
        )
    return _producer


async def produce(
    topic: str,
    value: str,
    key: Optional[str] = None,
    headers: Optional[dict[str, str]] = None,
) -> DeliveryResult:
    """
    Produce a single message and await delivery confirmation.

    Raises KafkaError on delivery failure — the caller must handle this
    and NOT mark the event as DURABLY_ACCEPTED.
    """
    if _producer is None:
        raise RuntimeError("Kafka producer has not been initialized.")

    encoded_headers = (
        [(k, v.encode("utf-8")) for k, v in headers.items()] if headers else None
    )

    record_metadata = await _producer.send_and_wait(
        topic,
        value=value,
        key=key,
        headers=encoded_headers,
    )
    return DeliveryResult(
        topic=record_metadata.topic,
        partition=record_metadata.partition,
        offset=record_metadata.offset,
    )
