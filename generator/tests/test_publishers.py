import asyncio
import json

import pytest

from habitat_generator.config import MessageBroker, Settings
from habitat_generator.publishers import build_publisher, connected
from habitat_generator.publishers.kafka import KafkaPublisher
from habitat_generator.publishers.rabbitmq import RabbitPublisher


class FakeDeliveredMessage:
    def partition(self):
        return 5

    def offset(self):
        return 42


class FakeAIOProducer:
    instances: list["FakeAIOProducer"] = []

    def __init__(self, config, buffer_timeout):
        self.config = config
        self.sent: list[tuple[str, bytes, bytes]] = []
        self.closed = False
        FakeAIOProducer.instances.append(self)

    async def produce(self, topic, value=None, key=None):
        self.sent.append((topic, key, value))
        delivered = asyncio.get_running_loop().create_future()
        delivered.set_result(FakeDeliveredMessage())
        return delivered

    async def flush(self):
        return 0

    async def close(self):
        self.closed = True


@pytest.fixture
def habitat_env(monkeypatch):
    for name in ("HABITAT_ID", "HABITAT_IDS", "HABITAT_RANGE", "MESSAGE_BROKER"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HABITAT_ID", "habitat_03")


def test_kafka_is_the_default_broker(habitat_env):
    settings = Settings()
    assert settings.message_broker is MessageBroker.KAFKA
    assert isinstance(build_publisher(settings), KafkaPublisher)


def test_rabbitmq_selected_from_env(habitat_env, monkeypatch):
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    assert isinstance(build_publisher(Settings()), RabbitPublisher)


def test_unknown_broker_rejected(habitat_env, monkeypatch):
    monkeypatch.setenv("MESSAGE_BROKER", "carrier_pigeon")
    with pytest.raises(ValueError):
        Settings()


def test_kafka_publisher_keys_messages_by_habitat():
    async def scenario():
        publisher = KafkaPublisher(
            "kafka:9092", "habitat.telemetry", producer_factory=FakeAIOProducer
        )
        async with connected(publisher):
            destination = await publisher.publish("habitat_03", {"counter": 1})
        return FakeAIOProducer.instances[-1], destination

    producer, destination = asyncio.run(scenario())

    assert destination == "habitat.telemetry[5]@42"
    topic, key, value = producer.sent[0]
    assert topic == "habitat.telemetry"
    assert key == b"habitat_03"
    assert json.loads(value) == {"counter": 1}
    assert producer.config["enable.idempotence"] is True
    assert producer.config["acks"] == "all"
    assert producer.closed
