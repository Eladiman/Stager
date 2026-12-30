"""Consumer loop tests with a fake AIOConsumer and a fake sink (real Kafka is tested in integration/).

The fake consumer plays a script: each `consume` returns the next batch of messages, or first runs a
rebalance step (assign / revoke / lost); when the script ends it stops the loop. Like the real client,
`close` revokes whatever is still owned, and the answer to a commit that nobody waits for arrives during
the next `consume`.
"""
from __future__ import annotations

import asyncio
import logging
import time

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from stager.messaging import KafkaConnection, TelemetryConsumer, consumer, consumer_config, offsets_to_commit

TOPIC = "habitat.telemetry"
CONNECTION = KafkaConnection(["kafka:9092"])


class FakeError:
    def __init__(self, fatal: bool) -> None:
        self._fatal = fatal

    def fatal(self) -> bool:
        return self._fatal

    def __str__(self) -> str:
        return "fatal error" if self._fatal else "broker transport failure"


class FakeMessage:
    def __init__(self, partition: int, offset: int, error: FakeError | None = None) -> None:
        self._partition, self._offset, self._error = partition, offset, error

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def key(self) -> bytes:
        return b"habitat_01"

    def value(self) -> bytes:
        return b"{}"

    def error(self) -> FakeError | None:
        return self._error


def msg(partition: int, offset: int) -> FakeMessage:
    return FakeMessage(partition, offset)


def assign(*partitions: int):
    return ("assign", partitions)


def revoke(*partitions: int):
    return ("revoke", partitions)


def lost(*partitions: int):
    return ("lost", partitions)


class FakeConsumer:
    def __init__(
        self, config: dict, script: list, failing_commits: int = 0, answers: list | None = None,
        final_commit_hangs: bool = False,
    ) -> None:
        self.config = config
        self.script = list(script)
        self.failing_commits = failing_commits
        self.answers = answers or []  # per commit: None (confirmed), an error, or "never"; then confirmed
        self.final_commit_hangs = final_commit_hangs
        self.unanswered: list[tuple] = []
        self.final_commits: list[dict[int, int]] = []
        self.telemetry: TelemetryConsumer | None = None
        self.callbacks: dict = {}
        self.commits: list[dict[int, int]] = []
        self.paused: list[list[int]] = []
        self.resumed: list[list[int]] = []
        self.owned: set[int] = set()
        self.closed = False

    async def subscribe(self, topics, on_assign, on_revoke, on_lost) -> None:
        assert topics == [TOPIC]
        self.callbacks = {"assign": on_assign, "revoke": on_revoke, "lost": on_lost}

    async def consume(self, num_messages: int, timeout: float):
        while self.unanswered:
            await self.config["on_commit"](*self.unanswered.pop(0))
        while self.script and isinstance(self.script[0], tuple):
            event, partitions = self.script.pop(0)
            await self._rebalance(event, partitions)
        if not self.script:
            self.telemetry.stop()
            return []
        return self.script.pop(0)

    async def _rebalance(self, event: str, partitions) -> None:
        if event == "assign":
            self.owned.update(partitions)
        else:
            self.owned.difference_update(partitions)
        await self.callbacks[event](self, [TopicPartition(TOPIC, p) for p in partitions])

    async def commit(self, offsets, asynchronous: bool) -> None:
        if not asynchronous:
            if self.final_commit_hangs:
                await asyncio.Event().wait()
            self.final_commits.append({tp.partition: tp.offset for tp in offsets})
        if self.failing_commits:
            self.failing_commits -= 1
            raise KafkaException("coordinator not available")
        self.commits.append({tp.partition: tp.offset for tp in offsets})
        if asynchronous:
            answer = self.answers.pop(0) if self.answers else None
            if answer != "never":
                self.unanswered.append((answer, offsets))

    async def pause(self, partitions) -> None:
        self.paused.append([tp.partition for tp in partitions])

    async def resume(self, partitions) -> None:
        self.resumed.append([tp.partition for tp in partitions])

    async def close(self) -> None:
        if self.owned:
            await self._rebalance("revoke", sorted(self.owned))
        self.closed = True


class FakeSink:
    def __init__(self) -> None:
        self.submitted: list[tuple[int, int]] = []
        self.offsets: dict[int, int] = {}
        self.pause: set[int] = set()
        self.sharing: list[int] = []
        self.released: list[tuple[list[int], float]] = []
        self.final: dict[int, int] = {}

    async def submit(self, partition, offset, key, value) -> None:
        self.submitted.append((partition, offset))
        self.offsets[partition] = offset + 1  # the fake writes instantly

    def committable(self, partition):
        return self.offsets.get(partition)

    def should_pause(self, partition, sharing) -> bool:
        self.sharing.append(sharing)
        return partition in self.pause

    def may_resume(self, partition, sharing) -> bool:
        return partition not in self.pause

    async def release(self, partitions, grace):
        self.released.append((sorted(partitions), grace))
        return {p: o for p, o in self.final.items() if p in partitions}


async def run(script: list, *, sink: FakeSink | None = None, commit_interval: float = 0.0, **fake):
    sink = sink or FakeSink()
    made: list[FakeConsumer] = []

    def factory(config):
        made.append(FakeConsumer(config, script, **fake))
        return made[-1]

    telemetry = TelemetryConsumer(
        sink, connection=CONNECTION, topic=TOPIC, group_id="stager",
        commit_interval=commit_interval, release_grace=5.0, consumer_factory=factory,
    )
    made[0].telemetry = telemetry
    await telemetry.run()
    return made[0], sink, telemetry


# ----------------------------------------------------------------------------- pure parts


def test_config_uses_kip_848_and_manual_commits():
    config = consumer_config(CONNECTION, "stager", "stager-1")
    assert config["group.protocol"] == "consumer"
    assert config["enable.auto.commit"] is False
    assert config["auto.offset.reset"] == "earliest"


def test_offsets_to_commit_only_moves_forward():
    committable = {0: 10, 1: None, 2: 7, 3: 5}.get
    assert offsets_to_commit([0, 1, 2, 3, 4], committable, {0: 8, 2: 7, 3: 6}) == {0: 10}


# ----------------------------------------------------------------------------- the loop


async def test_messages_are_submitted_in_order():
    _, sink, _ = await run([assign(0, 1), [msg(0, 5), msg(1, 3), msg(0, 6)], [msg(1, 4)]])
    assert sink.submitted == [(0, 5), (1, 3), (0, 6), (1, 4)]


async def test_only_moved_offsets_are_committed():
    kafka, _, _ = await run([assign(0), [msg(0, 5)], [], [msg(0, 6)]])
    assert kafka.commits == [{0: 6}, {0: 7}]  # nothing for the empty batch


async def test_commits_wait_for_the_interval():
    kafka, sink, _ = await run([assign(0), [msg(0, 5)], [msg(0, 6)]], commit_interval=3600)
    assert kafka.commits == []  # nothing during the loop; close() releases with no final offsets
    assert sink.released == [([0], 5.0)]


async def test_failed_commit_is_retried_at_the_next_interval(caplog):
    with caplog.at_level(logging.WARNING):
        kafka, _, _ = await run([assign(0), [msg(0, 5)], []], failing_commits=1)
    assert kafka.commits == [{0: 6}]
    assert "commit failed" in caplog.text


async def test_only_the_partition_the_sink_names_is_paused():
    sink = FakeSink()
    sink.pause = {1}
    kafka, _, _ = await run([assign(0, 1), [msg(1, 3)], []], sink=sink)
    assert (kafka.paused, kafka.resumed) == ([[1]], [])
    assert set(sink.sharing) == {2}  # the pod reads two partitions


class ResumingSink(FakeSink):
    """Asks to pause once; from then on allows resuming."""

    def __init__(self) -> None:
        super().__init__()
        self.paused_once = False

    def should_pause(self, partition, sharing) -> bool:
        if self.paused_once:
            return False
        self.paused_once = True
        return True

    def may_resume(self, partition, sharing) -> bool:
        return self.paused_once


async def test_paused_partition_resumes_when_the_sink_allows():
    kafka, _, _ = await run([assign(0), [msg(0, 1)], []], sink=ResumingSink())
    assert (kafka.paused, kafka.resumed) == ([[0]], [[0]])


async def test_transient_error_is_logged_and_the_loop_goes_on(caplog):
    with caplog.at_level(logging.WARNING):
        _, sink, _ = await run([assign(0), [FakeMessage(0, 0, FakeError(fatal=False)), msg(0, 1)]])
    assert sink.submitted == [(0, 1)]
    assert "broker transport failure" in caplog.text


async def test_fatal_error_stops_and_still_closes():
    sink = FakeSink()
    made: list[FakeConsumer] = []

    def factory(config):
        made.append(FakeConsumer(config, [assign(0), [FakeMessage(0, 0, FakeError(fatal=True))]]))
        return made[-1]

    telemetry = TelemetryConsumer(sink, connection=CONNECTION, topic=TOPIC, group_id="g",
                                  commit_interval=1.0, release_grace=5.0, consumer_factory=factory)
    made[0].telemetry = telemetry
    with pytest.raises(KafkaException):
        await telemetry.run()
    assert made[0].closed


async def test_refused_login_is_reported_once_and_forgotten_when_it_stops(monkeypatch, caplog):
    kafka, _, telemetry = await run([])
    refused = KafkaError(KafkaError._AUTHENTICATION, "invalid credentials")
    assert not telemetry.login_refused

    for _ in range(3):
        await kafka.config["error_cb"](refused)
    await kafka.config["error_cb"](KafkaError(KafkaError._ALL_BROKERS_DOWN, "3/3 brokers are down"))
    assert telemetry.login_refused
    assert caplog.text.count("invalid credentials") == 1 and "brokers are down" in caplog.text

    monkeypatch.setattr(consumer, "ERROR_WINDOW", 0.0)  # the last refusal is long ago
    assert not telemetry.login_refused


async def test_unreachable_broker_is_not_a_refused_login():
    kafka, _, telemetry = await run([])
    await kafka.config["error_cb"](KafkaError(KafkaError._TRANSPORT, "connection refused"))
    assert not telemetry.login_refused


# ----------------------------------------------------------------------------- rebalance


async def test_empty_assignment_is_ignored():
    _, _, telemetry = await run([assign(), assign(2), [msg(2, 0)], revoke(2), []])
    assert telemetry.owned == frozenset()


@pytest.mark.parametrize("answer", ["never", FakeError(fatal=False)], ids=["no answer", "refused"])
async def test_unconfirmed_commit_is_sent_again_and_reading_goes_on(answer):
    kafka, sink, _ = await run([assign(0), [msg(0, 5)], [], [msg(0, 6)], []], answers=[answer])

    assert sink.submitted == [(0, 5), (0, 6)]
    assert kafka.commits == [{0: 6}, {0: 6}, {0: 7}]  # sent again; once confirmed, not any more


async def test_hanging_final_commit_does_not_block_the_handover(monkeypatch, caplog):
    monkeypatch.setattr(consumer, "FINAL_COMMIT_TIMEOUT", 0.05)
    sink = FakeSink()
    sink.final = {0: 9}

    kafka, _, telemetry = await run(
        [assign(0, 1), [msg(0, 5)], revoke(0), [msg(1, 3)]], sink=sink, commit_interval=3600, final_commit_hangs=True
    )

    assert sink.submitted == [(0, 5), (1, 3)]  # it goes on with the partition it kept
    assert "final commit of {0: 9} failed" in caplog.text
    assert telemetry.owned == frozenset() and kafka.closed


async def test_loop_reports_that_it_moves():
    beats = []

    class SlowSink(FakeSink):
        async def submit(self, *message) -> None:
            beats.append((telemetry.last_beat, telemetry.reading))
            time.sleep(0.03)  # longer than the clock's resolution
            await super().submit(*message)

    sink = SlowSink()
    kafka = FakeConsumer({}, [assign(0), [msg(0, 1), msg(0, 2)], []])
    telemetry = kafka.telemetry = TelemetryConsumer(
        sink, connection=CONNECTION, topic=TOPIC, group_id="stager",
        commit_interval=3600, release_grace=5.0, consumer_factory=lambda config: kafka,
    )
    await telemetry.run()

    (first, reading), (second, _) = beats
    assert not reading                              # the first round had not finished
    assert first < second < telemetry.last_beat     # it moves after every message, not only every round
    assert telemetry.reading


async def test_revoke_releases_then_commits_the_final_offsets():
    sink = FakeSink()
    sink.final = {0: 9}
    kafka, _, telemetry = await run([assign(0, 1), [msg(0, 5)], revoke(0), []], sink=sink, commit_interval=3600)

    assert sink.released[0] == ([0], 5.0)
    assert kafka.commits[0] == {0: 9}
    assert kafka.final_commits[0] == {0: 9}  # it waited for Kafka's answer
    assert 0 not in telemetry.owned


async def test_lost_partitions_are_released_without_committing():
    sink = FakeSink()
    sink.final = {0: 9}
    kafka, _, telemetry = await run([assign(0), [msg(0, 5)], lost(0), []], sink=sink, commit_interval=3600)

    assert sink.released == [([0], 0.0)]
    assert kafka.commits == []
    assert telemetry.owned == frozenset()


async def test_close_releases_and_commits_everything_owned():
    sink = FakeSink()
    sink.final = {0: 6, 1: 4}
    kafka, _, _ = await run([assign(0, 1), [msg(0, 5), msg(1, 3)]], sink=sink, commit_interval=3600)

    assert sink.released == [([0, 1], 5.0)]
    assert kafka.commits == [{0: 6, 1: 4}] and kafka.closed
