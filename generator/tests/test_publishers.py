import asyncio
import json
from types import SimpleNamespace

import pytest

from habitat_generator.config import MessageBroker, Settings
from habitat_generator.partitioning import Partitioning
from habitat_generator.publishers import build_publisher, connected
from habitat_generator.publishers.kafka import KafkaPublisher
from habitat_generator.publishers.rabbitmq import RabbitPublisher

TOPIC = "habitat.telemetry"
HASHED_PARTITION = 17  # what the broker "chose" when no partition is given


class FakeDeliveredMessage:
    def __init__(self, partition: int, offset: int) -> None:
        self._partition = partition
        self._offset = offset

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset


def make_producer_class(partition_count: int | None = 24):
    """Fake AIOProducer; partition_count=None simulates a missing topic."""

    class FakeAIOProducer:
        last: "FakeAIOProducer | None" = None

        def __init__(self, config, buffer_timeout):
            self.config = config
            self.sent: list[dict] = []
            self.closed = False
            FakeAIOProducer.last = self

        async def list_topics(self, topic, timeout):
            if partition_count is None:
                return SimpleNamespace(topics={})
            partitions = {index: object() for index in range(partition_count)}
            return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions=partitions)})

        async def produce(self, topic, value=None, key=None, partition=None):
            self.sent.append({"topic": topic, "key": key, "value": value, "partition": partition})
            delivered = asyncio.get_running_loop().create_future()
            chosen = HASHED_PARTITION if partition is None else partition
            delivered.set_result(FakeDeliveredMessage(chosen, offset=42))
            return delivered

        async def flush(self):
            return 0

        async def close(self):
            self.closed = True

    return FakeAIOProducer


def publish_once(partitioning, habitat_id="habitat_03", producer_class=None):
    producer_class = producer_class or make_producer_class()

    async def scenario():
        publisher = KafkaPublisher(
            "kafka:9092",
            TOPIC,
            partitioning,
            producer_factory=producer_class,
            retry_delay_seconds=0,
        )
        async with connected(publisher):
            destination = await publisher.publish(habitat_id, {"counter": 1})
        return producer_class.last, destination

    return asyncio.run(scenario())


@pytest.fixture
def habitat_env(monkeypatch):
    for name in ("HABITAT_ID", "HABITAT_IDS", "HABITAT_RANGE", "MESSAGE_BROKER", "PARTITIONING"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HABITAT_ID", "habitat_03")


def test_kafka_with_habitat_number_partitioning_is_the_default(habitat_env):
    settings = Settings()
    assert settings.message_broker is MessageBroker.KAFKA
    assert settings.partitioning is Partitioning.HABITAT_NUMBER
    assert isinstance(build_publisher(settings), KafkaPublisher)


def test_rabbitmq_selected_from_env(habitat_env, monkeypatch):
    monkeypatch.setenv("MESSAGE_BROKER", "rabbitmq")
    assert isinstance(build_publisher(Settings()), RabbitPublisher)


@pytest.mark.parametrize("name", ["MESSAGE_BROKER", "PARTITIONING"])
def test_unknown_values_rejected(habitat_env, monkeypatch, name):
    monkeypatch.setenv(name, "carrier_pigeon")
    with pytest.raises(ValueError):
        Settings()


def test_habitat_number_mode_sends_to_the_habitats_partition():
    producer, destination = publish_once(Partitioning.HABITAT_NUMBER, "habitat_03")

    sent = producer.sent[0]
    assert sent["partition"] == 2
    assert sent["key"] == b"habitat_03"
    assert json.loads(sent["value"]) == {"counter": 1}
    assert destination == f"{TOPIC}[2]@42"
    assert producer.config["enable.idempotence"] is True
    assert producer.config["acks"] == "all"
    assert producer.closed


def test_key_hash_mode_lets_kafka_choose_the_partition():
    producer, destination = publish_once(Partitioning.KEY_HASH)

    assert producer.sent[0]["partition"] is None
    assert producer.sent[0]["key"] == b"habitat_03"
    assert destination == f"{TOPIC}[{HASHED_PARTITION}]@42"


def test_habitat_number_mode_fails_clearly_when_topic_is_missing():
    with pytest.raises(RuntimeError, match="does not exist"):
        publish_once(Partitioning.HABITAT_NUMBER, producer_class=make_producer_class(None))


def test_kafka_login_reaches_the_producer(habitat_env, monkeypatch):
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    monkeypatch.setenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256")
    monkeypatch.setenv("KAFKA_USERNAME", "generator")
    monkeypatch.setenv("KAFKA_PASSWORD", "test-password")
    producer_class = make_producer_class()

    async def scenario():
        publisher = KafkaPublisher("kafka:9092", TOPIC, producer_factory=producer_class, login=Settings().kafka_login)
        async with connected(publisher):
            return producer_class.last.config

    config = asyncio.run(scenario())
    assert (config["security.protocol"], config["sasl.mechanism"]) == ("SASL_PLAINTEXT", "SCRAM-SHA-256")
    assert (config["sasl.username"], config["sasl.password"]) == ("generator", "test-password")


def test_incomplete_kafka_login_is_rejected_without_showing_the_password(habitat_env, monkeypatch):
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    monkeypatch.setenv("KAFKA_PASSWORD", "test-password")
    with pytest.raises(ValueError, match="KAFKA_USERNAME") as error:
        Settings()
    assert "test-password" not in str(error.value)
