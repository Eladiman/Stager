"""RabbitMQ publisher: headers exchange, one durable queue per habitat bound on `habitat_id`."""
from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Iterable
from typing import Any

import aio_pika
from aio_pika.abc import AbstractExchange, AbstractRobustConnection
from aio_pika.exceptions import AMQPConnectionError

HABITAT_HEADER = "habitat_id"

logger = logging.getLogger(__name__)


def queue_name(habitat_id: str) -> str:
    return f"{habitat_id}.queue"


class RabbitPublisher:
    """Publishes habitat payloads to a headers exchange, routed by the `habitat_id` header."""

    def __init__(
        self,
        url: str,
        exchange_name: str,
        habitat_ids: Iterable[str],
        connect_attempts: int = 20,
        retry_delay_seconds: float = 3.0,
    ) -> None:
        self._url = url
        self._exchange_name = exchange_name
        self._habitat_ids = tuple(habitat_ids)
        self._connect_attempts = connect_attempts
        self._retry_delay_seconds = retry_delay_seconds
        self._connection: AbstractRobustConnection | None = None
        self._exchange: AbstractExchange | None = None

    async def connect(self) -> None:
        self._connection = await self._connect_with_retry()
        channel = await self._connection.channel()
        self._exchange = await channel.declare_exchange(
            self._exchange_name, aio_pika.ExchangeType.HEADERS, durable=True
        )
        for habitat_id in self._habitat_ids:
            queue = await channel.declare_queue(queue_name(habitat_id), durable=True)
            await queue.bind(
                self._exchange, arguments={"x-match": "all", HABITAT_HEADER: habitat_id}
            )
        logger.info(
            "RabbitMQ: bound %d habitat queue(s) to exchange %s",
            len(self._habitat_ids),
            self._exchange_name,
        )

    async def publish(self, habitat_id: str, payload: dict[str, Any]) -> str:
        """Send to the exchange; returns the queue the message is routed to."""
        if self._exchange is None:
            raise RuntimeError("publish() called before connect()")
        message = aio_pika.Message(
            body=json.dumps(payload).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={HABITAT_HEADER: habitat_id},
        )
        await self._exchange.publish(message, routing_key="")
        return queue_name(habitat_id)

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()
            self._connection = None
            self._exchange = None

    async def _connect_with_retry(self) -> AbstractRobustConnection:
        for attempt in range(1, self._connect_attempts + 1):
            try:
                return await aio_pika.connect_robust(self._url)
            except (AMQPConnectionError, OSError) as error:
                if attempt == self._connect_attempts:
                    raise
                logger.warning(
                    "RabbitMQ not reachable (attempt %d/%d): %s",
                    attempt,
                    self._connect_attempts,
                    error,
                )
                await asyncio.sleep(self._retry_delay_seconds)
        raise AssertionError("unreachable")
