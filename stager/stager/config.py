"""Stager settings. Each value comes from the first place that has it:

    1. the environment variable of the same name; inside a section, the names joined by two underscores
       (INPUT__KAFKA__GROUP_ID)
    2. the YAML file named by CONFIG_FILE, if set (a ConfigMap on OpenShift), with lower-case names
    3. the default below

By convention everything except the secrets is set in the file; `config/config.yaml` lists it all.
Read once at startup. An unknown name in the file is an error, so a typo cannot go unnoticed.

Secrets (environment only, never in the file):
    DATABASE_URL            postgresql://stager:stager@localhost:5432/habitat
    KAFKA_USERNAME          unset. Needed, with the password, unless security_protocol is PLAINTEXT.
    KAFKA_PASSWORD          unset.

Settings:
    logs:
    LOG_LEVEL               INFO
    LOG_FILE                unset = stdout only. A path = `run` also writes JSON lines there, for a log
                            collector such as a Fluent Bit sidecar. The folder must exist.
    LOG_FILE_MAX_MB         10. A new file starts at this size.
    LOG_FILE_COUNT          4. Files kept, the current one included; older ones are deleted.

    database:
    DATABASE_SCHEMA         stager. The schema that holds our tables; `migrate` creates it when it is missing.
                            Changing it later does not move existing tables.

    storage (applied by `python -m stager migrate`):
    RETENTION_DAYS          unset = keep data forever.
                            N = delete hypertable data and closed event intervals older than N days.
    CHUNK_INTERVAL_HOURS    168 (7 days). Size of new hypertable chunks; retention drops whole
                            chunks, so keep it well below RETENTION_DAYS (e.g. 1 hour for 1 day).

    ingestion:
    ENABLE_RAW_SNAPSHOTS    false. true = also keep every message as received, in root_snapshots. That is by
                            far the largest table; latest_snapshots always has each habitat's last message.
    STALE_AFTER_SECONDS     30. A habitat silent for longer is closed as stale: its open intervals
                            end at its last message.
    WATCHDOG_INTERVAL_SECONDS
                            5. How often each pod looks for silent habitats.
    REORDER_HOLD_SECONDS    1.5. How long a habitat's next message may wait for a missing earlier one.

    kafka: (the cluster, for reading and writing)
      bootstrap_servers     [localhost:9094] (the listener reachable from the host). Several nodes of the
                            cluster: when one is down, another is used.
      security_protocol     PLAINTEXT = no login. SASL_PLAINTEXT = username and password, no encryption.
      sasl_mechanism        unset. SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN.
      message_max_bytes     1000000. The largest message Kafka accepts. A dead letter is the original plus
                            headers, so let the dead-letter topic accept a little more than this.

    input: kafka:
      topics                [habitat.telemetry]. One topic; message key = habitat id.
      group_id              stager. All stager pods share this consumer group.
      commit_interval_seconds
                            1. How often finished offsets are committed to Kafka.
      max_messages_in_parallel_total
                            5000. Messages one pod may have read but not yet written, over all its
                            partitions. Each gets an equal share; reading it pauses at the share and resumes
                            at half. Checked between batches, so it can be exceeded by one batch (500).

    output: kafka: topics:
      dead_letter           habitat.telemetry.dlq. Invalid messages, original bytes plus headers.

    runtime:
    DATABASE_POOL_SIZE      10. Database connections per pod; at most this many writes run at once.
    SHUTDOWN_GRACE_SECONDS  20. On SIGTERM, how long writes in progress may take to finish.
    HEALTH_PORT             8081. Serves /healthz, /readyz and /metrics; 0 = any free port (tests).
    LIVENESS_TIMEOUT_SECONDS
                            120. /healthz fails when the reading loop has not moved for this long.
"""
from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
    YamlConfigSettingsSource,
)

Name = Annotated[str, Field(min_length=1)]


class Section(BaseModel):
    """A group of settings in the file; an unknown name in it is an error too."""

    model_config = ConfigDict(frozen=True, extra="forbid")


class KafkaCluster(Section):
    bootstrap_servers: list[Name] = Field(default=["localhost:9094"], min_length=1)
    security_protocol: Literal["PLAINTEXT", "SASL_PLAINTEXT"] = "PLAINTEXT"
    sasl_mechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512", "PLAIN"] | None = None
    message_max_bytes: int = Field(default=1_000_000, ge=1000, le=50_000_000)


class KafkaInput(Section):
    # One topic: progress is tracked by partition number, which two topics would share.
    topics: list[Name] = Field(default=["habitat.telemetry"], min_length=1, max_length=1)
    group_id: Name = "stager"
    commit_interval_seconds: float = Field(default=1.0, gt=0)
    max_messages_in_parallel_total: int = Field(default=5000, ge=1)


class Input(Section):
    kafka: KafkaInput = KafkaInput()


class OutputTopics(Section):
    dead_letter: Name = "habitat.telemetry.dlq"


class KafkaOutput(Section):
    topics: OutputTopics = OutputTopics()


class Output(Section):
    kafka: KafkaOutput = KafkaOutput()


class Settings(BaseSettings):
    # hide_input_in_errors: an error text must not show a password
    model_config = SettingsConfigDict(frozen=True, extra="forbid", env_nested_delimiter="__", hide_input_in_errors=True)

    database_url: str = "postgresql://stager:stager@localhost:5432/habitat"
    kafka_username: str | None = None
    kafka_password: SecretStr | None = None

    kafka: KafkaCluster = KafkaCluster()
    input: Input = Input()
    output: Output = Output()

    log_level: str = "INFO"
    log_file: Path | None = None
    log_file_max_mb: int = Field(default=10, ge=1)
    log_file_count: int = Field(default=4, ge=2)  # with 1, Python never rotates and the file grows forever

    database_schema: str = Field(default="stager", pattern=r"^[a-z_][a-z0-9_]{0,62}$")
    retention_days: int | None = Field(default=None, ge=1)
    chunk_interval_hours: int = Field(default=7 * 24, ge=1)

    enable_raw_snapshots: bool = False
    stale_after_seconds: int = Field(default=30, ge=1)
    watchdog_interval_seconds: float = Field(default=5.0, gt=0)
    reorder_hold_seconds: float = Field(default=1.5, gt=0)

    database_pool_size: int = Field(default=10, ge=1)
    shutdown_grace_seconds: float = Field(default=20.0, gt=0)
    health_port: int = Field(default=8081, ge=0, le=65535)
    liveness_timeout_seconds: float = Field(default=120.0, gt=0)

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        **_: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        """Where values come from, strongest first: arguments, environment, CONFIG_FILE, defaults."""
        path = os.environ.get("CONFIG_FILE")
        if not path:
            return init_settings, env_settings
        if not Path(path).is_file():  # the library would silently ignore it
            raise FileNotFoundError(f"CONFIG_FILE does not exist: {path}")
        return init_settings, env_settings, YamlConfigSettingsSource(
            settings_cls, yaml_file=path, yaml_file_encoding="utf-8"
        )

    @property
    def retention(self) -> timedelta | None:
        return None if self.retention_days is None else timedelta(days=self.retention_days)

    @property
    def chunk_interval(self) -> timedelta:
        return timedelta(hours=self.chunk_interval_hours)

    @property
    def stale_after(self) -> timedelta:
        return timedelta(seconds=self.stale_after_seconds)
