"""Send modes that shape the message stream, and the generator loop.

The active mode is chosen at startup from the GENERATOR_MODE environment variable
(see config.py); its tuning values come from environment variables too.
"""
from __future__ import annotations

import asyncio
import random
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from enum import StrEnum
from typing import Any, Protocol

Payload = dict[str, Any]
Publish = Callable[[Payload], Awaitable[None]]
Sleep = Callable[[float], Awaitable[None]]


class Mode(StrEnum):
    """Allowed values of GENERATOR_MODE."""

    REGULAR = "regular"
    STALE = "stale"
    OUT_OF_ORDER = "out_of_order"


class PayloadSource(Protocol):
    def next_payload(self) -> Payload: ...


class SendPolicy(ABC):
    """Decides which messages go out on each tick, and any extra silence after it."""

    @abstractmethod
    def messages_for_tick(self, payload: Payload) -> list[Payload]:
        """Return the messages to publish for this tick, in send order."""

    def silence_after_tick(self) -> float:
        """Extra seconds to stay silent after this tick, on top of the interval."""
        return 0.0


class RegularPolicy(SendPolicy):
    """GENERATOR_MODE=regular: every snapshot on time, in order."""

    def messages_for_tick(self, payload: Payload) -> list[Payload]:
        return [payload]


class StalePolicy(SendPolicy):
    """GENERATOR_MODE=stale: goes silent after every STALE_EVERY_MESSAGES messages."""

    def __init__(self, every_messages: int, silence_seconds: float) -> None:
        self._every_messages = every_messages
        self._silence_seconds = silence_seconds
        self._sent = 0

    def messages_for_tick(self, payload: Payload) -> list[Payload]:
        self._sent += 1
        return [payload]

    def silence_after_tick(self) -> float:
        if self._sent % self._every_messages == 0:
            return self._silence_seconds
        return 0.0


class OutOfOrderPolicy(SendPolicy):
    """GENERATOR_MODE=out_of_order: sometimes holds a snapshot and sends it after the next."""

    def __init__(self, probability: float, rng: random.Random) -> None:
        self._probability = probability
        self._rng = rng
        self._held: Payload | None = None

    def messages_for_tick(self, payload: Payload) -> list[Payload]:
        if self._held is not None:
            held, self._held = self._held, None
            return [payload, held]
        if self._rng.random() < self._probability:
            self._held = payload
            return []
        return [payload]


async def run_generator(
    source: PayloadSource,
    policy: SendPolicy,
    publish: Publish,
    interval_seconds: float,
    sleep: Sleep = asyncio.sleep,
    max_ticks: int | None = None,
) -> None:
    """Produce one snapshot per tick and publish what the policy lets through."""
    tick = 0
    while max_ticks is None or tick < max_ticks:
        for message in policy.messages_for_tick(source.next_payload()):
            await publish(message)
        await sleep(interval_seconds + policy.silence_after_tick())
        tick += 1
