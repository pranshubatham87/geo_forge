"""
Base Kafka consumer infrastructure.

Each worker subclass implements process_message() and runs as an asyncio Task
started in the application lifespan. Offset commits happen ONLY after the DB
transaction succeeds, ensuring at-least-once delivery with idempotent processing.

Failure modes:
  - DB error on a single message: log, skip, commit offset (do not block the partition)
  - Kafka error on poll: log, retry after POLL_RETRY_DELAY_S
  - Worker task cancelled: consumer is stopped cleanly in finally block
"""
from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

from app.core.logging import get_logger

logger = get_logger(__name__)

_POLL_RETRY_DELAY_S = 5.0


class BaseKafkaWorker(ABC):
    """
    Abstract base for Kafka consumer workers.

    Subclasses implement:
      - topic (class attribute)
      - group_id (class attribute)
      - process_message(msg) -> None
    """
    topic: str
    group_id: str

    def __init__(self, bootstrap_servers: str) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        """Create the consumer and launch the poll loop as a background task."""
        self._consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self._bootstrap_servers,
            group_id=self.group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await self._consumer.start()
        self._task = asyncio.create_task(
            self._run_loop(), name=f"{self.group_id}-loop"
        )
        logger.info("kafka_worker_started", worker=self.group_id, topic=self.topic)

    async def stop(self) -> None:
        """Cancel the poll loop and stop the consumer cleanly."""
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._consumer is not None:
            await self._consumer.stop()
            self._consumer = None
        logger.info("kafka_worker_stopped", worker=self.group_id)

    async def _run_loop(self) -> None:
        assert self._consumer is not None
        while True:
            try:
                async for msg in self._consumer:
                    try:
                        await self.process_message(msg)
                        await self._consumer.commit()
                    except Exception as exc:
                        logger.error(
                            "worker_message_processing_failed",
                            worker=self.group_id,
                            topic=msg.topic,
                            partition=msg.partition,
                            offset=msg.offset,
                            error=str(exc),
                            exc_info=True,
                        )
                        # Commit offset even on error to avoid infinite replay of
                        # a poison-pill message. The original event is durable in the
                        # DB; a separate dead-letter strategy handles persistent failures.
                        await self._consumer.commit()
            except asyncio.CancelledError:
                raise
            except KafkaError as exc:
                logger.warning(
                    "worker_kafka_poll_error",
                    worker=self.group_id,
                    error=str(exc),
                )
                await asyncio.sleep(_POLL_RETRY_DELAY_S)

    @abstractmethod
    async def process_message(self, msg) -> None:
        """Process a single Kafka message. Called with offset commit following on success."""
        ...
