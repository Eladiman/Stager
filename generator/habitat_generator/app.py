"""Wires settings, simulator, send mode and publisher together."""
from __future__ import annotations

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
from habitat_generator.publisher import RabbitPublisher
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


async def run(settings: Settings) -> None:
    rng = random.Random(settings.seed)
    simulator = HabitatSimulator(settings.habitat_id, rng, settings.state_change_probability)
    policy = build_policy(settings, rng)
    logger.info("Starting %s in %s mode", settings.habitat_id, settings.generator_mode)

    async with RabbitPublisher(
        url=settings.rabbitmq_url,
        exchange_name=settings.exchange_name,
        queue_name=settings.resolved_queue_name,
        habitat_id=settings.habitat_id,
    ) as publisher:

        async def publish(payload: Payload) -> None:
            await publisher.publish(payload)
            logger.info("Sent counter=%s ts=%s", payload["counter"], payload["timestamp"])

        await run_generator(simulator, policy, publish, settings.interval_seconds)
