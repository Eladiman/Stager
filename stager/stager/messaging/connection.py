"""How the consumer and the dead-letter producer reach the Kafka cluster and log in."""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

PLAINTEXT = "PLAINTEXT"


@dataclass(frozen=True)
class KafkaConnection:
    bootstrap_servers: Sequence[str]  # a few nodes of the cluster: any one that answers names the others
    security_protocol: str = PLAINTEXT
    sasl_mechanism: str | None = None
    username: str | None = None
    password: str | None = field(default=None, repr=False)  # never in a log or an error text
    message_max_bytes: int = 1_000_000

    def __post_init__(self) -> None:
        logs_in = self.security_protocol != PLAINTEXT
        if logs_in and not (self.sasl_mechanism and self.username and self.password):
            raise ValueError(f"{self.security_protocol} needs sasl_mechanism, KAFKA_USERNAME and KAFKA_PASSWORD")
        if not logs_in and (self.username or self.password):
            raise ValueError("KAFKA_USERNAME or KAFKA_PASSWORD is set, but security_protocol PLAINTEXT has no login")

    def client_config(self) -> dict[str, Any]:
        """The settings every Kafka client of this pod shares."""
        config: dict[str, Any] = {
            "bootstrap.servers": ",".join(self.bootstrap_servers),
            "security.protocol": self.security_protocol,
            "message.max.bytes": self.message_max_bytes,
        }
        if self.security_protocol != PLAINTEXT:
            config |= {
                "sasl.mechanism": self.sasl_mechanism,
                "sasl.username": self.username,
                "sasl.password": self.password,
            }
        return config
