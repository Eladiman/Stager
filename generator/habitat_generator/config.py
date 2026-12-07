"""Generator settings. Every field is read from the environment variable of the same name.

Environment variables:
    HABITAT_ID                  required, e.g. habitat_05
    RABBITMQ_URL                amqp://guest:guest@localhost:5672/
    EXCHANGE_NAME               habitat.telemetry (headers exchange)
    QUEUE_NAME                  default: <HABITAT_ID>.queue

    GENERATOR_MODE              regular | stale | out_of_order   (default: regular)
    INTERVAL_SECONDS            5.0
    STATE_CHANGE_PROBABILITY    0.1   chance per message that the habitat state changes

    stale mode:
    STALE_EVERY_MESSAGES        12    go silent after every N messages
    STALE_SILENCE_SECONDS       40    length of the silence, must be > 30

    out_of_order mode:
    OUT_OF_ORDER_PROBABILITY    0.2   chance a message is held and sent after the next one

    SEED                        optional, makes the random stream reproducible
    LOG_LEVEL                   INFO
"""
from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from habitat_generator.modes import Mode

STALE_THRESHOLD_SECONDS = 30


class Settings(BaseSettings):
    model_config = SettingsConfigDict(frozen=True)

    habitat_id: str = Field(pattern=r"^habitat_\d{2}$")
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    exchange_name: str = "habitat.telemetry"
    queue_name: str | None = None

    generator_mode: Mode = Mode.REGULAR
    interval_seconds: float = Field(default=5.0, gt=0)
    state_change_probability: float = Field(default=0.1, ge=0, le=1)

    stale_every_messages: int = Field(default=12, ge=1)
    stale_silence_seconds: float = Field(default=40.0, gt=STALE_THRESHOLD_SECONDS)

    out_of_order_probability: float = Field(default=0.2, ge=0, le=1)

    seed: int | None = None
    log_level: str = "INFO"

    @property
    def resolved_queue_name(self) -> str:
        return self.queue_name or f"{self.habitat_id}.queue"
