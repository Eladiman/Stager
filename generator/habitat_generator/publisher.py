"""RabbitMQ publisher: declares the headers exchange and habitat queue, then publishes."""
from __future__ import annotations

import asyncio
import json
import logging
from types import TracebackType
from typing import Any

import aio_pika
from aio_pika.abc import AbstractExchange, AbstractRobustConnection
from aio_pika.exceptions import AMQPConnectionError

HABITAT_HEADER = "habitat_id"

logger = logging.getLogger(__name__)


class RabbitPublisher:
    """Publishes one habitat's payloads to a headers exchange, routed by `habitat_id`."""

    def __init__(
        self,
        url: str,
        exchange_name: str,
        queue_name: str,
        habitat_id: str,
        connect_attempts: int = 20,
        retry_delay_seconds: float = 3.0,
    ) -> None:
        self._url = url
        self._exchange_name = exchange_name
        self._queue_name = queue_name
        self._habitat_id = habitat_id
        self._connect_attempts = connect_attempts
        self._retry_delay_seconds = retry_delay_seconds
        self._connection: AbstractRobustConnection | None = None
        self._exchange: AbstractExchange | None = None

    async def __aenter__(self) -> RabbitPublisher:
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self.close()

    async def connect(self) -> None:
        self._connection = await self._connect_with_retry()
        channel = await self._connection.channel()
        self._exchange = await channel.declare_exchange(
            self._exchange_name, aio_pika.ExchangeType.HEADERS, durable=True
        )
        queue = await channel.declare_queue(self._queue_name, durable=True)
        await queue.bind(
            self._exchange,
            arguments={"x-match": "all", HABITAT_HEADER: self._habitat_id},
        )
        logger.info(
            "Bound queue %s to exchange %s on %s=%s",
            self._queue_name,
            self._exchange_name,
            HABITAT_HEADER,
            self._habitat_id,
        )

    async def publish(self, payload: dict[str, Any]) -> None:
        if self._exchange is None:
            raise RuntimeError("publish() called before connect()")
        message = aio_pika.Message(
            body=json.dumps(payload).encode(),
            content_type="application/json",
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            headers={HABITAT_HEADER: self._habitat_id},
        )
        await self._exchange.publish(message, routing_key="")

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
