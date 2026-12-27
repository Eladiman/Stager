"""The stager pod: build the adapters, wire them together, run until told to stop (composition root).

    pool → repository → processor ← consumer
                │           └──→ dead-letter producer
                └─────→ watchdog

    health (/healthz, /readyz) asks the consumer, the processor and the repository

On SIGTERM (OpenShift) or Ctrl+C the consumer finishes its batch and closes. Closing releases every
partition (writes in progress get SHUTDOWN_GRACE_SECONDS), commits their offsets and leaves the group
at once, so other pods take over within about a second. Then the watchdog, the producer and the pool stop.
"""
from __future__ import annotations

import asyncio
import logging
import signal
import socket

import asyncpg

from stager.config import Settings
from stager.messaging import DeadLetterProducer, TelemetryConsumer
from stager.monitoring import Health, build_app, serve
from stager.persistence import Repository
from stager.pipeline import Processor, Watchdog

logger = logging.getLogger(__name__)


async def run(settings: Settings, stop: asyncio.Event | None = None) -> None:
    """Consume until `stop` is set (by default: on SIGTERM or SIGINT)."""
    stop = stop or _stop_on_signals()
    pod = socket.gethostname()  # the pod name on OpenShift: names this member in the Kafka group
    pool = await asyncpg.create_pool(settings.database_url, min_size=1, max_size=settings.database_pool_size)
    dead_letter = DeadLetterProducer(
        settings.kafka_bootstrap_servers, settings.kafka_dlq_topic,
        source_topic=settings.kafka_topic, client_id=f"{pod}-dead-letter",
    )
    repository = Repository(pool, stale_after=settings.stale_after, raw_snapshots=settings.enable_raw_snapshots)
    watchdog = Watchdog(
        repository, first_after=settings.stale_after_seconds, interval=settings.watchdog_interval_seconds
    )
    processor = Processor(
        repository,
        hold_seconds=settings.reorder_hold_seconds,
        max_in_flight=settings.max_in_flight_per_partition,
        dead_letter=dead_letter.send,
    )
    consumer = TelemetryConsumer(
        processor,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic,
        group_id=settings.kafka_group_id,
        commit_interval=settings.commit_interval_seconds,
        release_grace=settings.shutdown_grace_seconds,
        client_id=pod,
    )
    health = Health(consumer, processor, repository.ping, stuck_after=settings.liveness_timeout_seconds)
    background = [
        asyncio.create_task(_stop_when(stop, consumer)),
        asyncio.create_task(watchdog.run(), name="watchdog"),
    ]
    logger.info("stager %s: reading %s as group %s", pod, settings.kafka_topic, settings.kafka_group_id)
    try:
        async with serve(build_app(health), settings.health_port):
            await consumer.run()
    finally:
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)  # a sweep rolls back before the pool closes
        await processor.close(grace=settings.shutdown_grace_seconds)
        await dead_letter.close()
        await pool.close()
        logger.info("stager %s: stopped", pod)


async def _stop_when(stop: asyncio.Event, consumer: TelemetryConsumer) -> None:
    await stop.wait()
    logger.info("stopping: finishing the current batch, then handing partitions back")
    consumer.stop()


def _stop_on_signals() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows has no loop signal handlers (dev only)
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))
    return stop
