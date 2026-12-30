"""Dead-letter producer: invalid messages go to their own topic, unchanged, with the reason in headers.

The key and value are sent exactly as they were read, so a fixed message can be re-sent as is.
Headers say why and where it came from:
    dlq.reason       why the parser rejected it
    dlq.topic        the topic it was read from
    dlq.partition    its partition there
    dlq.offset       its offset there

Uses the plain confluent-kafka Producer: the asyncio AIOProducer rejects headers. Dead letters are
rare, so each one is sent and confirmed (flush) in a worker thread, keeping the event loop free.
"""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

from confluent_kafka import KafkaError, KafkaException, Producer

from stager.messaging.connection import KafkaConnection

Key = bytes | str | None
Value = bytes | str
Headers = list[tuple[str, bytes]]


def dead_letter_headers(source_topic: str, partition: int, offset: int, reason: str) -> Headers:
    return [
        ("dlq.reason", reason.encode()),
        ("dlq.topic", source_topic.encode()),
        ("dlq.partition", str(partition).encode()),
        ("dlq.offset", str(offset).encode()),
    ]


class DeadLetterProducer:
    def __init__(
        self,
        connection: KafkaConnection,
        topic: str,
        *,
        source_topic: str,
        client_id: str = "stager-dead-letter",
        delivery_timeout: float = 30.0,
        producer_factory: Callable[[dict[str, Any]], Producer] = Producer,
    ) -> None:
        self._topic = topic
        self._source_topic = source_topic
        self._timeout = delivery_timeout
        self._producer = producer_factory({
            **connection.client_config(),
            "client.id": client_id,
            "acks": "all",               # confirmed by every in-sync replica
            "enable.idempotence": True,  # a retry never writes it twice
        })

    async def send(self, partition: int, offset: int, key: Key, value: Value, reason: str) -> None:
        """Send one dead letter and wait until Kafka confirms it; raises if it was not delivered."""
        failed: list[KafkaError] = []
        self._producer.produce(
            self._topic,
            value=value,
            key=key,
            headers=dead_letter_headers(self._source_topic, partition, offset, reason),
            on_delivery=lambda error, _message: failed.append(error) if error else None,
        )
        unsent = await asyncio.to_thread(self._producer.flush, self._timeout)
        if failed:
            raise KafkaException(failed[0])
        if unsent:
            raise KafkaException(KafkaError(KafkaError._MSG_TIMED_OUT, "dead letter not confirmed in time"))

    async def close(self) -> None:
        await asyncio.to_thread(self._producer.flush, self._timeout)
