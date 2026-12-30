"""Which Kafka offset a partition may commit: just below the lowest message not yet finished.

Messages of one partition finish out of order: they wait in the reorder buffer, and habitats are
written in parallel. After a crash Kafka resends everything from the committed offset, so a partition
may only commit up to its lowest unfinished message. A resent message that was already written is a
duplicate and harmless.

Pure: no Kafka client. The consumer (step 6) tracks what it reads and commits what this says.
"""
from __future__ import annotations


class OffsetTracker:
    def __init__(self) -> None:
        self._unfinished: dict[int, set[int]] = {}  # partition -> offsets read but not finished
        self._next: dict[int, int] = {}             # partition -> the offset after the highest read

    def track(self, partition: int, offset: int) -> None:
        """A message was read from Kafka."""
        self._unfinished.setdefault(partition, set()).add(offset)
        self._next[partition] = max(self._next.get(partition, 0), offset + 1)

    def done(self, partition: int, offset: int) -> None:
        """A message is finished: written to the database, or sent to the dead-letter topic."""
        self._unfinished.get(partition, set()).discard(offset)

    def committable(self, partition: int) -> int | None:
        """The offset to commit (Kafka's "next to read"); None if nothing was read on this partition."""
        if partition not in self._next:
            return None
        unfinished = self._unfinished[partition]
        return min(unfinished) if unfinished else self._next[partition]

    def unfinished(self, partition: int) -> int:
        """How many messages of this partition are still in flight (for backpressure in step 6)."""
        return len(self._unfinished.get(partition, ()))

    def forget(self, partition: int) -> None:
        """The partition moved to another pod."""
        self._unfinished.pop(partition, None)
        self._next.pop(partition, None)
