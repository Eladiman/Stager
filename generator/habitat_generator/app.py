"""Wires settings, simulators, send modes and the publisher together."""
from __future__ import annotations

import asyncio
import logging
import random

from habitat_generator.config import Settings
from habitat_generator.modes import (
    Mode,
    OutOfOrderPolicy,
    Payload,
    RegularPolicy,
    SendPolicy,
    StalePolicy,
    run_generator,
)
from habitat_generator.publishers import Publisher, build_publisher, connected
from habitat_generator.simulator import HabitatSimulator

logger = logging.getLogger("habitat_generator")


def build_policy(settings: Settings, rng: random.Random) -> SendPolicy:
    match settings.generator_mode:
        case Mode.REGULAR:
            return RegularPolicy()
        case Mode.STALE:
            return StalePolicy(settings.stale_every_messages, settings.stale_silence_seconds)
        case Mode.OUT_OF_ORDER:
            return OutOfOrderPolicy(settings.out_of_order_probability, rng)


def habitat_rng(settings: Settings, index: int) -> random.Random:
    """One independent random stream per habitat; reproducible when SEED is set."""
    return random.Random(None if settings.seed is None else settings.seed + index)


async def run_habitat(
    settings: Settings, habitat_id: str, rng: random.Random, publisher: Publisher
) -> None:
    simulator = HabitatSimulator(
        habitat_id, rng, settings.state_change_probability, zone=settings.zone
    )
    policy = build_policy(settings, rng)

    async def publish(payload: Payload) -> None:
        destination = await publisher.publish(habitat_id, payload)
        logger.info(
            "%s sent counter=%s ts=%s -> %s",
            habitat_id,
            payload["counter"],
            payload["timestamp"],
            destination,
        )

    # Spread the first send over one interval so many habitats don't publish in bursts.
    await asyncio.sleep(rng.uniform(0, settings.interval_seconds))
    await run_generator(simulator, policy, publish, settings.interval_seconds)


async def run(settings: Settings) -> None:
    habitat_ids = settings.resolved_habitat_ids
    logger.info(
        "Starting %d habitat(s) %s..%s via %s in %s mode, every %ss",
        len(habitat_ids),
        habitat_ids[0],
        habitat_ids[-1],
        settings.message_broker,
        settings.generator_mode,
        settings.interval_seconds,
    )
    async with connected(build_publisher(settings)) as publisher:
        async with asyncio.TaskGroup() as group:
            for index, habitat_id in enumerate(habitat_ids):
                group.create_task(
                    run_habitat(settings, habitat_id, habitat_rng(settings, index), publisher)
                )
