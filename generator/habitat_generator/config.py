"""Generator settings. Every field is read from the environment variable of the same name.

Environment variables:
    Habitats this process simulates — set exactly one of:
    HABITAT_ID                  one habitat, e.g. habitat_05
    HABITAT_IDS                 comma list, e.g. habitat_01,habitat_04
    HABITAT_RANGE               inclusive numeric range, e.g. 7-56 -> habitat_07 .. habitat_56

    MESSAGE_BROKER              kafka | rabbitmq   (default: kafka)

    kafka:
    KAFKA_BOOTSTRAP_SERVERS     localhost:9092   (several nodes: comma list)
    KAFKA_SECURITY_PROTOCOL     PLAINTEXT = no login | SASL_PLAINTEXT = username and password
    KAFKA_SASL_MECHANISM        SCRAM-SHA-256 | SCRAM-SHA-512 | PLAIN   (with a login)
    KAFKA_USERNAME, KAFKA_PASSWORD
    KAFKA_TOPIC                 habitat.telemetry   (message key = habitat id)
    PARTITIONING                habitat_number | key_hash   (default: habitat_number)
                                habitat_number: partition = (habitat number - 1) % partitions
                                key_hash: Kafka's default murmur2 hash of the key

    rabbitmq:
    RABBITMQ_URL                amqp://guest:guest@localhost:5672/
    EXCHANGE_NAME               habitat.telemetry (headers exchange)

    GENERATOR_MODE              regular | stale | out_of_order   (default: regular)
    INTERVAL_SECONDS            5.0   per habitat
    STATE_CHANGE_PROBABILITY    0.1   chance per message that the habitat state changes

    stale mode:
    STALE_EVERY_MESSAGES        12    go silent after every N messages
    STALE_SILENCE_SECONDS       40    length of the silence, must be > 30

    out_of_order mode:
    OUT_OF_ORDER_PROBABILITY    0.2   chance a message is held and sent after the next one

    PAYLOAD_TIMEZONE            Asia/Jerusalem   zone of timestamp / captured_at (sent with offset)

    SEED                        optional, makes the random stream reproducible
    LOG_LEVEL                   INFO logs every sent message; WARNING keeps high-rate runs quiet
"""
from __future__ import annotations

import re
from enum import StrEnum
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from habitat_generator.modes import Mode
from habitat_generator.partitioning import Partitioning

STALE_THRESHOLD_SECONDS = 30
HABITAT_ID_PATTERN = re.compile(r"^habitat_\d{2,}$")
RANGE_PATTERN = re.compile(r"^\s*(\d+)\s*-\s*(\d+)\s*$")


class MessageBroker(StrEnum):
    """Allowed values of MESSAGE_BROKER."""

    KAFKA = "kafka"
    RABBITMQ = "rabbitmq"


def format_habitat_id(number: int) -> str:
    return f"habitat_{number:02d}"


def parse_habitat_range(text: str) -> tuple[str, ...]:
    match = RANGE_PATTERN.match(text)
    if match is None:
        raise ValueError(f"HABITAT_RANGE must look like '7-56', got {text!r}")
    first, last = int(match[1]), int(match[2])
    if first < 1 or last < first:
        raise ValueError(f"HABITAT_RANGE must be ascending and start at 1 or more, got {text!r}")
    return tuple(format_habitat_id(n) for n in range(first, last + 1))


def parse_habitat_list(text: str) -> tuple[str, ...]:
    return tuple(item.strip() for item in text.split(",") if item.strip())


class Settings(BaseSettings):
    model_config = SettingsConfigDict(frozen=True, hide_input_in_errors=True)  # an error must not show a password

    habitat_id: str | None = None
    habitat_ids: str | None = None
    habitat_range: str | None = None

    message_broker: MessageBroker = MessageBroker.KAFKA
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_security_protocol: Literal["PLAINTEXT", "SASL_PLAINTEXT"] = "PLAINTEXT"
    kafka_sasl_mechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512", "PLAIN"] | None = None
    kafka_username: str | None = None
    kafka_password: SecretStr | None = None
    kafka_topic: str = "habitat.telemetry"
    partitioning: Partitioning = Partitioning.HABITAT_NUMBER
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    exchange_name: str = "habitat.telemetry"

    generator_mode: Mode = Mode.REGULAR
    interval_seconds: float = Field(default=5.0, gt=0)
    state_change_probability: float = Field(default=0.1, ge=0, le=1)

    stale_every_messages: int = Field(default=12, ge=1)
    stale_silence_seconds: float = Field(default=40.0, gt=STALE_THRESHOLD_SECONDS)

    out_of_order_probability: float = Field(default=0.2, ge=0, le=1)

    payload_timezone: str = "Asia/Jerusalem"

    seed: int | None = None
    log_level: str = "INFO"

    @field_validator("payload_timezone")
    @classmethod
    def _check_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except (ZoneInfoNotFoundError, ValueError) as error:
            raise ValueError(f"PAYLOAD_TIMEZONE is not a known time zone: {value!r}") from error
        return value

    @model_validator(mode="after")
    def _check_kafka_login(self) -> Settings:
        login = (self.kafka_sasl_mechanism, self.kafka_username, self.kafka_password)
        if self.kafka_security_protocol != "PLAINTEXT" and not all(login):
            raise ValueError("SASL_PLAINTEXT needs KAFKA_SASL_MECHANISM, KAFKA_USERNAME and KAFKA_PASSWORD")
        return self

    @property
    def kafka_login(self) -> dict[str, str]:
        """The Kafka client's login settings; empty without a login."""
        if self.kafka_security_protocol == "PLAINTEXT":
            return {}
        return {
            "security.protocol": self.kafka_security_protocol,
            "sasl.mechanism": self.kafka_sasl_mechanism or "",
            "sasl.username": self.kafka_username or "",
            "sasl.password": self.kafka_password.get_secret_value() if self.kafka_password else "",
        }

    @model_validator(mode="after")
    def _check_habitats(self) -> Settings:
        sources = [self.habitat_id, self.habitat_ids, self.habitat_range]
        if sum(source is not None for source in sources) != 1:
            raise ValueError("Set exactly one of HABITAT_ID, HABITAT_IDS or HABITAT_RANGE")
        ids = self.resolved_habitat_ids
        if not ids:
            raise ValueError("No habitat ids configured")
        invalid = [habitat for habitat in ids if not HABITAT_ID_PATTERN.match(habitat)]
        if invalid:
            raise ValueError(f"Habitat ids must look like habitat_05: {invalid}")
        if len(set(ids)) != len(ids):
            raise ValueError(f"Duplicate habitat ids: {ids}")
        return self

    @property
    def resolved_habitat_ids(self) -> tuple[str, ...]:
        if self.habitat_id is not None:
            return (self.habitat_id,)
        if self.habitat_ids is not None:
            return parse_habitat_list(self.habitat_ids)
        return parse_habitat_range(self.habitat_range or "")

    @property
    def zone(self) -> ZoneInfo:
        return ZoneInfo(self.payload_timezone)
