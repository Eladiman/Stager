"""Kafka publisher: one topic, message key = habitat_id so each habitat stays in one partition."""
from __future__ import annotations

import json
import logging
from typing import Any

from confluent_kafka.aio import AIOProducer

logger = logging.getLogger(__name__)


def producer_config(bootstrap_servers: str, client_id: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        # Durable, ordered, no duplicates from producer retries.
        "acks": "all",
        "enable.idempotence": True,
        # Java-compatible key hashing, so any client maps a habitat to the same partition.
        "partitioner": "murmur2_random",
        "linger.ms": 5,
    }


class KafkaPublisher:
    """Publishes habitat payloads to a Kafka topic keyed by habitat id.

    The key carries the habitat id (AIOProducer batch mode does not support headers);
    consumers validate it against the payload's `target_habitat`.
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        client_id: str = "habitat-generator",
        producer_factory: type[AIOProducer] = AIOProducer,
    ) -> None:
        self._config = producer_config(bootstrap_servers, client_id)
        self._topic = topic
        self._producer_factory = producer_factory
        self._producer: AIOProducer | None = None

    async def connect(self) -> None:
        self._producer = self._producer_factory(self._config, buffer_timeout=0.1)
        logger.info(
            "Kafka: producing to topic %s on %s", self._topic, self._config["bootstrap.servers"]
        )

    async def publish(self, habitat_id: str, payload: dict[str, Any]) -> str:
        """Send and wait for the broker's ack; returns where it landed, e.g. `habitat.telemetry[5]@42`."""
        if self._producer is None:
            raise RuntimeError("publish() called before connect()")
        delivery = await self._producer.produce(
            self._topic, value=json.dumps(payload).encode(), key=habitat_id.encode()
        )
        message = await delivery
        return f"{self._topic}[{message.partition()}]@{message.offset()}"

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.flush()
            await self._producer.close()
            self._producer = None
