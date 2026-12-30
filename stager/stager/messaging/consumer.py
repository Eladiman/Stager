"""Kafka consumer: reads habitat telemetry into the processor, and commits only what is written.

One task runs the loop, in order (so the consumer is never called from two places at once):
    consume a batch → submit each message → pause / resume partitions → commit every COMMIT_INTERVAL

The loop never waits for Kafka's answer to a commit: if Kafka froze meanwhile, the answer might never
come. An offset counts as committed only when `_on_commit` confirms it; until then every round sends it
again. Only the last commit before giving partitions up waits, for at most FINAL_COMMIT_TIMEOUT.

Rebalance (KIP-848: the broker assigns partitions, incrementally and sticky):
    assigned    remember them; habitats are seeded and loaded lazily on their first message
    revoked     the sink releases them (writes in progress finish) → commit its final offsets.
                close() runs this too, so shutdown and rebalance are one path.
    lost        another pod may already own them: release at once, commit nothing

A refused login is not an exception: the client reports it to `_on_error` and tries again by itself, forever.

The consumer depends on a `Sink` protocol, not on the pipeline: the processor satisfies it.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Collection, Iterable
from typing import Any, Protocol

from confluent_kafka import KafkaError, KafkaException, Message, TopicPartition
from confluent_kafka.aio import AIOConsumer

from stager.messaging.connection import KafkaConnection

logger = logging.getLogger(__name__)

FINAL_COMMIT_TIMEOUT = 5.0  # seconds
ERROR_WINDOW = 30.0  # seconds; a refused login is repeated about twice a second, so once per window is enough


class Sink(Protocol):
    """Where the consumer delivers messages; the Processor provides it."""

    async def submit(self, partition: int, offset: int, key: bytes | None, value: bytes) -> None: ...

    def committable(self, partition: int) -> int | None: ...

    def should_pause(self, partition: int, sharing: int) -> bool: ...  # sharing = partitions this pod reads

    def may_resume(self, partition: int, sharing: int) -> bool: ...

    async def release(self, partitions: Collection[int], grace: float) -> dict[int, int]: ...


def consumer_config(connection: KafkaConnection, group_id: str, client_id: str) -> dict[str, Any]:
    return {
        **connection.client_config(),
        "group.id": group_id,
        "client.id": client_id,
        "group.protocol": "consumer",     # KIP-848: the broker assigns partitions, incrementally
        "enable.auto.commit": False,      # we commit only what is written to the database
        "auto.offset.reset": "earliest",  # a new group starts at the oldest message Kafka still holds
    }


def offsets_to_commit(
    partitions: Iterable[int], committable: Callable[[int], int | None], committed: dict[int, int]
) -> dict[int, int]:
    """The partitions whose committable offset moved past what was last committed."""
    moved = {}
    for partition in partitions:
        offset = committable(partition)
        if offset is not None and offset > committed.get(partition, -1):
            moved[partition] = offset
    return moved


class TelemetryConsumer:
    def __init__(
        self,
        sink: Sink,
        *,
        connection: KafkaConnection,
        topic: str,
        group_id: str,
        commit_interval: float,
        release_grace: float,
        client_id: str = "stager",
        batch_size: int = 500,
        poll_timeout: float = 0.5,
        consumer_factory: Callable[[dict[str, Any]], AIOConsumer] = AIOConsumer,
    ) -> None:
        self._sink = sink
        self._topic = topic
        self._commit_interval = commit_interval
        self._grace = release_grace
        self._batch_size = batch_size
        self._poll_timeout = poll_timeout
        config = consumer_config(connection, group_id, client_id)
        self._consumer = consumer_factory({**config, "on_commit": self._on_commit, "error_cb": self._on_error})
        self._owned: set[int] = set()
        self._paused: set[int] = set()
        self._committed: dict[int, int] = {}  # confirmed by Kafka
        self._next_commit = 0.0
        self._running = False
        self._last_beat = time.monotonic()
        self._reading = False
        self._logged_errors: dict[int, float] = {}  # error code -> when it was last logged
        self._login_refused_at: float | None = None

    @property
    def owned(self) -> frozenset[int]:
        return frozenset(self._owned)

    @property
    def paused(self) -> frozenset[int]:
        return frozenset(self._paused)

    @property
    def last_beat(self) -> float:
        """When the loop last moved (time.monotonic): after every round and every message."""
        return self._last_beat

    @property
    def reading(self) -> bool:
        """Whether the loop has completed a round."""
        return self._reading

    @property
    def login_refused(self) -> bool:
        """Whether Kafka refused the username or password just now."""
        return self._login_refused_at is not None and time.monotonic() - self._login_refused_at < ERROR_WINDOW

    async def run(self) -> None:
        """Consume until `stop()`; then close, which releases and commits every owned partition."""
        await self._consumer.subscribe(
            [self._topic], on_assign=self._on_assign, on_revoke=self._on_revoke, on_lost=self._on_lost
        )
        self._running = True
        self._next_commit = time.monotonic() + self._commit_interval
        try:
            while self._running:
                await self._step()
        finally:
            await self._consumer.close()

    def stop(self) -> None:
        """Finish the current batch, then close (the loop checks this between batches)."""
        self._running = False

    # ------------------------------------------------------------------------- the loop

    async def _step(self) -> None:
        for message in await self._consumer.consume(num_messages=self._batch_size, timeout=self._poll_timeout):
            await self._deliver(message)
            self._last_beat = time.monotonic()
        await self._apply_backpressure()
        if time.monotonic() >= self._next_commit:
            await self._commit_progress()
            self._next_commit = time.monotonic() + self._commit_interval
        self._last_beat = time.monotonic()
        self._reading = True

    async def _deliver(self, message: Message) -> None:
        error = message.error()
        if error is None:
            await self._sink.submit(message.partition(), message.offset(), message.key(), message.value())
        elif error.fatal():
            raise KafkaException(error)
        else:
            logger.warning("Kafka: %s", error)  # transient: the client retries by itself

    async def _on_error(self, error: KafkaError) -> None:
        """Trouble with the connection itself; the client keeps trying, so it is only reported."""
        now = time.monotonic()
        if error.code() in (KafkaError._AUTHENTICATION, KafkaError.SASL_AUTHENTICATION_FAILED):
            self._login_refused_at = now
        if now - self._logged_errors.get(error.code(), -ERROR_WINDOW) >= ERROR_WINDOW:
            self._logged_errors[error.code()] = now
            logger.warning("Kafka: %s", error)

    async def _apply_backpressure(self) -> None:
        sharing = len(self._owned)
        pause = sorted(p for p in self._owned - self._paused if self._sink.should_pause(p, sharing))
        resume = sorted(p for p in self._paused if self._sink.may_resume(p, sharing))
        if pause:
            await self._consumer.pause(self._partitions(pause))
            self._paused.update(pause)
            logger.warning("paused partitions %s: writes are behind", pause)
        if resume:
            await self._consumer.resume(self._partitions(resume))
            self._paused.difference_update(resume)
            logger.info("resumed partitions %s", resume)

    async def _commit_progress(self) -> None:
        """Send the offsets that moved; Kafka's answer comes later, to `_on_commit`."""
        offsets = offsets_to_commit(self._owned, self._sink.committable, self._committed)
        if not offsets:
            return
        try:
            await self._consumer.commit(offsets=self._at(offsets), asynchronous=True)
        except KafkaException as error:
            logger.warning("Kafka: commit failed, retried at the next interval: %s", error)

    async def _on_commit(self, error: KafkaError | None, partitions: list[TopicPartition]) -> None:
        for p in partitions:
            failed = error or p.error
            if failed:
                logger.warning(
                    "Kafka: commit of partition %d failed, retried at the next interval: %s", p.partition, failed
                )
            elif p.partition in self._owned:
                self._committed[p.partition] = max(p.offset, self._committed.get(p.partition, -1))

    async def _commit_final(self, offsets: dict[int, int]) -> None:
        """Before giving partitions up, wait for the answer: their next owner starts from these offsets."""
        offsets = {p: o for p, o in offsets.items() if o > self._committed.get(p, -1)}
        if not offsets:
            return
        try:
            async with asyncio.timeout(FINAL_COMMIT_TIMEOUT):
                await self._consumer.commit(offsets=self._at(offsets), asynchronous=False)
        except (KafkaException, TimeoutError) as error:
            logger.warning("Kafka: final commit of %s failed, its messages will be read again: %r", offsets, error)

    # ------------------------------------------------------------------------- rebalance callbacks

    async def _on_assign(self, _consumer: AIOConsumer, partitions: list[TopicPartition]) -> None:
        if partitions:  # after a revoke the client also calls this with an empty list
            self._owned.update(p.partition for p in partitions)
            logger.info("assigned partitions %s", sorted(p.partition for p in partitions))

    async def _on_revoke(self, _consumer: AIOConsumer, partitions: list[TopicPartition]) -> None:
        moved = {p.partition for p in partitions}
        final = await self._sink.release(moved, self._grace)
        await self._commit_final(final)
        self._forget(moved)
        logger.info("revoked partitions %s, finished up to %s", sorted(moved), final)

    async def _on_lost(self, _consumer: AIOConsumer, partitions: list[TopicPartition]) -> None:
        lost = {p.partition for p in partitions}
        await self._sink.release(lost, grace=0.0)
        self._forget(lost)
        logger.warning("lost partitions %s: nothing committed for them", sorted(lost))

    def _forget(self, partitions: set[int]) -> None:
        self._owned -= partitions
        self._paused -= partitions
        for partition in partitions:
            self._committed.pop(partition, None)

    def _at(self, offsets: dict[int, int]) -> list[TopicPartition]:
        return [TopicPartition(self._topic, p, o) for p, o in offsets.items()]

    def _partitions(self, partitions: Iterable[int]) -> list[TopicPartition]:
        return [TopicPartition(self._topic, p) for p in partitions]
