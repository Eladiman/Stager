import asyncio
import random

import pytest

from habitat_generator.app import build_policy
from habitat_generator.config import Settings
from habitat_generator.modes import (
    Mode,
    OutOfOrderPolicy,
    RegularPolicy,
    StalePolicy,
    run_generator,
)


class CountingSource:
    def __init__(self) -> None:
        self.counter = 0

    def next_payload(self) -> dict:
        self.counter += 1
        return {"counter": self.counter}


def run_ticks(policy, ticks: int) -> tuple[list[int], list[float]]:
    sent: list[int] = []
    sleeps: list[float] = []

    async def publish(message: dict) -> None:
        sent.append(message["counter"])

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    asyncio.run(run_generator(CountingSource(), policy, publish, 5.0, sleep, max_ticks=ticks))
    return sent, sleeps


def test_regular_sends_every_message_in_order():
    sent, sleeps = run_ticks(RegularPolicy(), ticks=4)
    assert sent == [1, 2, 3, 4]
    assert sleeps == [5.0] * 4


def test_stale_goes_silent_longer_than_30_seconds():
    sent, sleeps = run_ticks(StalePolicy(every_messages=3, silence_seconds=40), ticks=6)
    assert sent == [1, 2, 3, 4, 5, 6]
    assert sleeps == [5.0, 5.0, 45.0, 5.0, 5.0, 45.0]


def test_out_of_order_sends_held_message_after_newer_one():
    sent, _ = run_ticks(OutOfOrderPolicy(probability=1.0, rng=random.Random(0)), ticks=4)
    assert sent == [2, 1, 4, 3]


def test_out_of_order_with_zero_probability_is_regular():
    sent, _ = run_ticks(OutOfOrderPolicy(probability=0.0, rng=random.Random(0)), ticks=3)
    assert sent == [1, 2, 3]


@pytest.mark.parametrize(
    ("mode", "policy_type"),
    [("regular", RegularPolicy), ("stale", StalePolicy), ("out_of_order", OutOfOrderPolicy)],
)
def test_mode_is_selected_from_env(monkeypatch, mode, policy_type):
    monkeypatch.setenv("HABITAT_ID", "habitat_01")
    monkeypatch.setenv("GENERATOR_MODE", mode)
    settings = Settings()
    assert settings.generator_mode == Mode(mode)
    assert isinstance(build_policy(settings, random.Random()), policy_type)


def test_stale_silence_must_exceed_30_seconds(monkeypatch):
    monkeypatch.setenv("HABITAT_ID", "habitat_01")
    monkeypatch.setenv("STALE_SILENCE_SECONDS", "20")
    with pytest.raises(ValueError):
        Settings()


def test_unknown_mode_is_rejected(monkeypatch):
    monkeypatch.setenv("HABITAT_ID", "habitat_01")
    monkeypatch.setenv("GENERATOR_MODE", "chaos")
    with pytest.raises(ValueError):
        Settings()
