"""Dead-letter producer tests with a fake confluent-kafka Producer (real Kafka is tested in step 6b)."""
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from stager.messaging import DeadLetterProducer, KafkaConnection, dead_letter_headers

RAW = b'{"target_habitat": "habitat_01", "counter": '  # cut off: not valid JSON


class FakeProducer:
    """Records what is produced; flush delivers it, or fails it with `error`, or leaves `unsent`."""

    def __init__(self, config: dict[str, Any], error: KafkaError | None = None, unsent: int = 0) -> None:
        self.config = config
        self.error = error
        self.unsent = unsent
        self.sent: list[dict[str, Any]] = []
        self._pending: list = []

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None) -> None:
        self.sent.append({"topic": topic, "value": value, "key": key, "headers": headers})
        self._pending.append(on_delivery)

    def flush(self, timeout: float) -> int:
        if self.unsent:
            return self.unsent
        for on_delivery in self._pending:
            on_delivery(self.error, None)
        self._pending.clear()
        return 0


def producer(**fake) -> tuple[DeadLetterProducer, list[FakeProducer]]:
    made: list[FakeProducer] = []

    def factory(config):
        made.append(FakeProducer(config, **fake))
        return made[-1]

    return DeadLetterProducer(KafkaConnection(["kafka:9092"], message_max_bytes=5_000_000), "habitat.telemetry.dlq", source_topic="habitat.telemetry",
                              producer_factory=factory), made


def test_headers_say_why_and_where_from():
    assert dead_letter_headers("habitat.telemetry", 3, 42, "counter: field required") == [
        ("dlq.reason", b"counter: field required"),
        ("dlq.topic", b"habitat.telemetry"),
        ("dlq.partition", b"3"),
        ("dlq.offset", b"42"),
    ]


def test_reason_is_utf8_encoded():
    assert dead_letter_headers("t", 0, 0, "bad name: ‘שרק’")[0] == ("dlq.reason", "bad name: ‘שרק’".encode())


async def test_message_is_sent_unchanged_to_the_dead_letter_topic():
    dead_letter, (fake,) = producer()

    await dead_letter.send(3, 42, b"habitat_01", RAW, "invalid JSON")

    (sent,) = fake.sent
    assert (sent["topic"], sent["key"], sent["value"]) == ("habitat.telemetry.dlq", b"habitat_01", RAW)
    assert sent["headers"] == dead_letter_headers("habitat.telemetry", 3, 42, "invalid JSON")


async def test_delivery_error_raises():
    dead_letter, _ = producer(error=KafkaError(KafkaError._TRANSPORT, "broker down"))
    with pytest.raises(KafkaException):
        await dead_letter.send(3, 42, b"habitat_01", RAW, "invalid JSON")


async def test_not_confirmed_in_time_raises():
    dead_letter, _ = producer(unsent=1)
    with pytest.raises(KafkaException):
        await dead_letter.send(3, 42, b"habitat_01", RAW, "invalid JSON")


def test_producer_is_durable_and_idempotent():
    _, (fake,) = producer()
    assert fake.config["acks"] == "all" and fake.config["enable.idempotence"] is True
    assert fake.config["bootstrap.servers"] == "kafka:9092"
    assert fake.config["message.max.bytes"] == 5_000_000  # or a large invalid message could not be sent on
