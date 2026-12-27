"""The pod's numbers, served at /metrics.

Three metrics carry a `habitat_id` label, to filter by habitat; habitats are few (hundreds at most).
Never label with offsets, counters or timestamps: every new value would create a new series.

`stager_last_message_timestamp_seconds` is a time, not an age, because a pod keeps the value of a
habitat that moved to another pod. The age, over all pods:
    time() - max by (habitat_id) (stager_last_message_timestamp_seconds)
"""
from __future__ import annotations

from collections.abc import Callable

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

UNKNOWN_HABITAT = "unknown"  # an invalid message: the id inside it cannot be trusted
WRITE_BUCKETS = (.0025, .005, .0075, .01, .015, .025, .05, .1, .25, .5, 1, 2.5, 5)
DELAY_BUCKETS = (.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 1800, 7200)


class Metrics:
    def __init__(self) -> None:
        self.registry = registry = CollectorRegistry()
        self.messages = Counter(
            "stager_messages", "Messages handled, by result", ["habitat_id", "result"], registry=registry
        )
        self.last_message = Gauge(
            "stager_last_message_timestamp_seconds", "Timestamp of the last message that moved the habitat's state",
            ["habitat_id"], registry=registry,
        )
        self.stale_closes = Counter(
            "stager_stale_closes", "Times the watchdog closed the habitat as silent", ["habitat_id"], registry=registry
        )
        self.retractions = Counter(
            "stager_retractions", "Stale closes undone: the habitat was only delayed", registry=registry
        )
        self.write_seconds = Histogram(
            "stager_write_seconds", "Time to write one message, with the wait for a connection",
            buckets=WRITE_BUCKETS, registry=registry,
        )
        self.delay_seconds = Histogram(
            "stager_delay_seconds", "From a message's timestamp until it is in the database",
            buckets=DELAY_BUCKETS, registry=registry,
        )
        self.write_errors = Counter("stager_write_errors", "Failed writes, each tried again", registry=registry)
        self.part_failures = Counter(
            "stager_part_failures", "Parts of a message rolled back alone", ["part"], registry=registry
        )
        self.lost_messages = Counter("stager_lost_messages", "Messages missing by their counter", registry=registry)
        self.interval_changes = Counter("stager_interval_changes", "Event rows opened or closed", registry=registry)

    def watch(self, name: str, text: str, read: Callable[[], float]) -> None:
        """A value that is read only when somebody asks for /metrics."""
        Gauge(name, text, registry=self.registry).set_function(read)
