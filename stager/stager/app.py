"""The stager pod: build the adapters, wire them together, run until told to stop (composition root).

    pool → repository → metered store → processor ← consumer
                              │           └──→ dead-letter producer
                              └─────→ watchdog

    health (/healthz, /readyz) asks the consumer, the processor and the repository;
    /metrics serves what the metered store counted, and the state of the consumer and the processor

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
from stager.messaging import DeadLetterProducer, KafkaConnection, TelemetryConsumer
from stager.monitoring import Health, Metrics, build_app, serve
from stager.persistence import Repository, server_settings
from stager.pipeline import MeteredStore, Processor, Watchdog, metered_dead_letter

logger = logging.getLogger(__name__)

MAX_BATCH = 500  # messages taken from Kafka at once


async def run(settings: Settings, stop: asyncio.Event | None = None) -> None:
    """Consume until `stop` is set (by default: on SIGTERM or SIGINT)."""
    stop = stop or _stop_on_signals()
    pod = socket.gethostname()  # the pod name on OpenShift: names this member in the Kafka group
    kafka, source = _kafka_connection(settings), settings.input.kafka
    [topic] = source.topics
    pool = await asyncpg.create_pool(
        settings.database_url, min_size=1, max_size=settings.database_pool_size,
        server_settings=server_settings(settings.database_schema),
    )
    dead_letter = DeadLetterProducer(
        kafka, settings.output.kafka.topics.dead_letter, source_topic=topic, client_id=f"{pod}-dead-letter"
    )
    repository = Repository(pool, stale_after=settings.stale_after, raw_snapshots=settings.enable_raw_snapshots)
    metrics = Metrics()
    store = MeteredStore(repository, metrics)
    watchdog = Watchdog(
        store, first_after=settings.stale_after_seconds, interval=settings.watchdog_interval_seconds
    )
    processor = Processor(
        store,
        hold_seconds=settings.reorder_hold_seconds,
        max_in_flight=source.max_messages_in_parallel_total,
        dead_letter=metered_dead_letter(dead_letter.send, metrics),
    )
    consumer = TelemetryConsumer(
        processor,
        connection=kafka,
        topic=topic,
        group_id=source.group_id,
        commit_interval=source.commit_interval_seconds,
        release_grace=settings.shutdown_grace_seconds,
        client_id=pod,
        batch_size=min(MAX_BATCH, source.max_messages_in_parallel_total),
    )
    _watch(metrics, consumer, processor)
    health = Health(consumer, processor, repository.ping, stuck_after=settings.liveness_timeout_seconds)
    background = [
        asyncio.create_task(_stop_when(stop, consumer)),
        asyncio.create_task(watchdog.run(), name="watchdog"),
    ]
    logger.info("stager %s: reading %s as group %s", pod, topic, source.group_id)
    try:
        async with serve(build_app(health, metrics.registry), settings.health_port):
            await consumer.run()
    finally:
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)  # a sweep rolls back before the pool closes
        await processor.close(grace=settings.shutdown_grace_seconds)
        await dead_letter.close()
        await pool.close()
        logger.info("stager %s: stopped", pod)


def _kafka_connection(settings: Settings) -> KafkaConnection:
    cluster, password = settings.kafka, settings.kafka_password
    return KafkaConnection(
        bootstrap_servers=cluster.bootstrap_servers,
        security_protocol=cluster.security_protocol,
        sasl_mechanism=cluster.sasl_mechanism,
        username=settings.kafka_username,
        password=password.get_secret_value() if password else None,
        message_max_bytes=cluster.message_max_bytes,
    )


def _watch(metrics: Metrics, consumer: TelemetryConsumer, processor: Processor) -> None:
    """The pod's state, read whenever /metrics is asked."""
    metrics.watch(
        "stager_unfinished_messages", "Messages read from Kafka but not written yet",
        lambda: sum(processor.unfinished(partition) for partition in consumer.owned),
    )
    metrics.watch("stager_owned_partitions", "Partitions this pod reads", lambda: len(consumer.owned))
    metrics.watch("stager_paused_partitions", "Partitions paused: writes are behind", lambda: len(consumer.paused))
    metrics.watch("stager_stuck_habitats", "Habitats whose write keeps failing", lambda: len(processor.stuck))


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
