"""Offset tracker tests: a partition commits only up to its lowest unfinished message."""
from stager.messaging import OffsetTracker


def tracked(partition: int, *offsets: int) -> OffsetTracker:
    tracker = OffsetTracker()
    for offset in offsets:
        tracker.track(partition, offset)
    return tracker


def test_nothing_read_nothing_to_commit():
    assert OffsetTracker().committable(3) is None


def test_finished_in_order_commits_after_the_highest():
    tracker = tracked(3, 100, 101, 102)
    for offset in (100, 101, 102):
        tracker.done(3, offset)
    assert tracker.committable(3) == 103


def test_unfinished_message_holds_the_commit_back():
    tracker = tracked(3, 100, 101, 102, 103)
    for offset in (100, 102, 103):
        tracker.done(3, offset)
    assert tracker.committable(3) == 101  # 101 is still in the reorder buffer
    tracker.done(3, 101)
    assert tracker.committable(3) == 104


def test_nothing_finished_commits_nothing_new():
    assert tracked(3, 100, 101).committable(3) == 100


def test_dead_lettered_message_counts_as_finished():
    tracker = tracked(3, 100, 101)
    tracker.done(3, 100)  # written to the database
    tracker.done(3, 101)  # invalid: sent to the dead-letter topic
    assert tracker.committable(3) == 102


def test_partitions_are_independent():
    tracker = tracked(3, 100)
    tracker.track(5, 7)
    tracker.done(5, 7)
    assert (tracker.committable(3), tracker.committable(5)) == (100, 8)


def test_unfinished_counts_messages_in_flight():
    tracker = tracked(3, 100, 101, 102)
    tracker.done(3, 101)
    assert (tracker.unfinished(3), tracker.unfinished(9)) == (2, 0)


def test_forget_resets_a_partition():
    tracker = tracked(3, 100, 101)
    tracker.forget(3)
    assert (tracker.committable(3), tracker.unfinished(3)) == (None, 0)


def test_done_of_unknown_offsets_is_harmless():
    tracker = tracked(3, 100)
    tracker.done(3, 999)
    tracker.done(9, 1)
    assert tracker.committable(3) == 100


def test_partition_need_not_start_at_zero():
    tracker = tracked(3, 5_000_000)
    tracker.done(3, 5_000_000)
    assert tracker.committable(3) == 5_000_001
