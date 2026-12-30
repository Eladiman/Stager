"""Kafka publisher: one topic, message key = habitat_id, partition chosen by PARTITIONING."""
from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from confluent_kafka.aio import AIOProducer

from habitat_generator.partitioning import Partitioning, habitat_partition

logger = logging.getLogger(__name__)


def producer_config(bootstrap_servers: str, client_id: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": client_id,
        # Durable, ordered, no duplicates from producer retries.
        "acks": "all",
        "enable.idempotence": True,
        # Used only in key_hash mode: Java-compatible key hashing.
        "partitioner": "murmur2_random",
        "linger.ms": 5,
    }


class KafkaPublisher:
    """Publishes habitat payloads to a Kafka topic keyed by habitat id.

    The key carries the habitat id (AIOProducer batch mode does not support headers);
    consumers validate it against the payload's `target_habitat`. In habitat_number mode the
    partition is set explicitly from the habitat number (see partitioning.py).
    """

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        partitioning: Partitioning = Partitioning.HABITAT_NUMBER,
        client_id: str = "habitat-generator",
        producer_factory: type[AIOProducer] = AIOProducer,
        metadata_attempts: int = 10,
        retry_delay_seconds: float = 3.0,
        login: dict[str, str] | None = None,
    ) -> None:
        self._config = {**producer_config(bootstrap_servers, client_id), **(login or {})}
        self._topic = topic
        self._partitioning = partitioning
        self._producer_factory = producer_factory
        self._metadata_attempts = metadata_attempts
        self._retry_delay_seconds = retry_delay_seconds
        self._producer: AIOProducer | None = None
        self._partition_count: int | None = None

    async def connect(self) -> None:
        self._producer = self._producer_factory(self._config, buffer_timeout=0.1)
        if self._partitioning is Partitioning.HABITAT_NUMBER:
            self._partition_count = await self._fetch_partition_count()
        logger.info(
            "Kafka: producing to topic %s on %s, partitioning=%s%s",
            self._topic,
            self._config["bootstrap.servers"],
            self._partitioning,
            f" over {self._partition_count} partitions" if self._partition_count else "",
        )

    async def publish(self, habitat_id: str, payload: dict[str, Any]) -> str:
        """Send and wait for the broker's ack; returns where it landed, e.g. `habitat.telemetry[5]@42`."""
        if self._producer is None:
            raise RuntimeError("publish() called before connect()")
        extra: dict[str, int] = {}
        if self._partition_count is not None:
            extra["partition"] = habitat_partition(habitat_id, self._partition_count)
        delivery = await self._producer.produce(
            self._topic, value=json.dumps(payload).encode(), key=habitat_id.encode(), **extra
        )
        message = await delivery
        return f"{self._topic}[{message.partition()}]@{message.offset()}"

    async def close(self) -> None:
        if self._producer is not None:
            await self._producer.flush()
            await self._producer.close()
            self._producer = None

    async def _fetch_partition_count(self) -> int:
        """Read the topic's partition count from the broker, so the rule always matches the topic."""
        assert self._producer is not None
        for attempt in range(1, self._metadata_attempts + 1):
            metadata = await self._producer.list_topics(self._topic, timeout=10)
            topic = metadata.topics.get(self._topic)
            if topic is not None and topic.error is None and topic.partitions:
                return len(topic.partitions)
            if attempt == self._metadata_attempts:
                break
            logger.warning(
                "Kafka topic %s not available yet (attempt %d/%d)",
                self._topic,
                attempt,
                self._metadata_attempts,
            )
            await asyncio.sleep(self._retry_delay_seconds)
        raise RuntimeError(f"Kafka topic {self._topic!r} does not exist or has no partitions")
