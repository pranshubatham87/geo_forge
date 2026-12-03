"""
WebSocket Notification Consumer.

Consumes the ws-notifications Kafka topic and fans out each message to all
WebSocket clients belonging to the target tenant.

Delivery guarantee: best-effort (auto_commit=True). A WebSocket delivery
failure (slow/dead client) is logged but does not block the consumer or
cause reprocessing. This is intentional — WebSocket delivery is inherently
unreliable and clients should handle reconnection and missed events.
"""
from __future__ import annotations

import asyncio
import json
from typing import Optional

from aiokafka import AIOKafkaConsumer
from aiokafka.errors import KafkaError

from app.core.logging import get_logger
from app.kafka.producer import TOPIC_WS_NOTIFICATIONS
from app.websocket.manager import ConnectionManager

logger = get_logger(__name__)

_POLL_RETRY_DELAY_S = 5.0


class WSNotificationConsumer:
    """
    Background asyncio task that bridges the ws-notifications Kafka topic
    to connected WebSocket clients.
    """

    def __init__(self, bootstrap_servers: str, manager: ConnectionManager) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._manager = manager
        self._consumer: Optional[AIOKafkaConsumer] = None
        self._task: Optional[asyncio.Task] = None

    async def start(self) -> None:
        """Create the AIOKafkaConsumer and launch the poll loop as a background task."""
        self._consumer = AIOKafkaConsumer(
            TOPIC_WS_NOTIFICATIONS,
            bootstrap_servers=self._bootstrap_servers,
            group_id="ws-notification-consumer",
            auto_offset_reset="latest",
            enable_auto_commit=True,
        )
        await self._consumer.start()
        self._task = asyncio.create_task(
            self._run_loop(), name="ws-notification-consumer-loop"
        )
        logger.info(
            "ws_notification_consumer_started",
            topic=TOPIC_WS_NOTIFICATIONS,
        )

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
        logger.info("ws_notification_consumer_stopped")

    async def _run_loop(self) -> None:
        assert self._consumer is not None
        while True:
            try:
                async for msg in self._consumer:
                    try:
                        await self._handle_message(msg)
                    except Exception as exc:
                        logger.error(
                            "ws_notification_handle_error",
                            error=str(exc),
                            exc_info=True,
                        )
            except asyncio.CancelledError:
                raise
            except KafkaError as exc:
                logger.warning(
                    "ws_notification_kafka_error",
                    error=str(exc),
                )
                await asyncio.sleep(_POLL_RETRY_DELAY_S)

    async def _handle_message(self, msg) -> None:
        raw = msg.value
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")

        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            logger.warning("ws_notification_bad_json", error=str(exc))
            return

        tenant_id = data.get("tenant_id")
        if not tenant_id:
            logger.warning("ws_notification_missing_tenant_id")
            return

        delivered = await self._manager.broadcast_to_tenant(tenant_id, raw)
        logger.debug(
            "ws_notification_broadcast",
            tenant_id=tenant_id,
            delivered=delivered,
        )
