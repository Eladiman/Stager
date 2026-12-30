"""Message broker publishers. Select one with the MESSAGE_BROKER environment variable."""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any, Protocol

from habitat_generator.config import MessageBroker, Settings


class Publisher(Protocol):
    async def connect(self) -> None: ...

    async def publish(self, habitat_id: str, payload: dict[str, Any]) -> str:
        """Send one payload; returns a short description of where it went, for logging."""
        ...

    async def close(self) -> None: ...


@asynccontextmanager
async def connected(publisher: Publisher) -> AsyncIterator[Publisher]:
    """Connect a publisher for the duration of the block and always close it."""
    await publisher.connect()
    try:
        yield publisher
    finally:
        await publisher.close()


def build_publisher(settings: Settings) -> Publisher:
    # Imported lazily so the unused broker's client library is never loaded.
    match settings.message_broker:
        case MessageBroker.KAFKA:
            from habitat_generator.publishers.kafka import KafkaPublisher

            return KafkaPublisher(
                settings.kafka_bootstrap_servers, settings.kafka_topic, settings.partitioning,
                login=settings.kafka_login,
            )
        case MessageBroker.RABBITMQ:
            from habitat_generator.publishers.rabbitmq import RabbitPublisher

            return RabbitPublisher(
                settings.rabbitmq_url, settings.exchange_name, settings.resolved_habitat_ids
            )
