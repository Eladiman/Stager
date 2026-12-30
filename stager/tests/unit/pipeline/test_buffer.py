"""Reorder buffer tests with fake times.

Message #n is sent at ts(n) (5 s apart). `now` is the pod's stopwatch in seconds. `drain` plays a free
worker: it takes everything that may go now. The hold window is 1.5 s.
"""
from datetime import datetime, timedelta, timezone

from stager.domain import LastSeen
from stager.pipeline.buffer import ReorderBuffer

T = datetime(2026, 12, 15, 14, 55, 0, tzinfo=timezone.utc)
H = "habitat_01"


def ts(n: int) -> datetime:
    return T + timedelta(seconds=5 * n)


def buffer(last: int | None = 10) -> ReorderBuffer[str]:
    """A buffer whose habitat has already written message #last (None: a new habitat)."""
    reorder = ReorderBuffer[str](hold_seconds=1.5)
    reorder.seed(H, None if last is None else LastSeen(last, ts(last)))
    return reorder


def push(reorder: ReorderBuffer[str], n: int, now: float, *, at: datetime | None = None, habitat: str = H) -> None:
    reorder.push(habitat, n, at or ts(n), f"#{n}", now)


def drain(reorder: ReorderBuffer[str], now: float, habitat: str = H) -> list[str]:
    taken = []
    while (item := reorder.take(habitat, now)) is not None:
        taken.append(item)
    return taken


# ----------------------------------------------------------------------------- released at once


def test_empty_lane_has_nothing():
    assert drain(buffer(), 0.0) == []


def test_next_in_line_goes_at_once():
    reorder = buffer()
    push(reorder, 11, 0.0)
    assert drain(reorder, 0.0) == ["#11"]


def test_new_habitat_without_state_goes_at_once():
    reorder = ReorderBuffer[str](hold_seconds=1.5)
    push(reorder, 5, 0.0)
    assert drain(reorder, 0.0) == ["#5"]


def test_counter_reset_goes_at_once_after_older_messages():
    reorder = buffer()
    push(reorder, 1, 0.0, at=ts(12))  # producer restarted: counter back to 1, newer time
    push(reorder, 11, 0.0)
    assert drain(reorder, 0.0) == ["#11", "#1"]


def test_duplicate_late_and_clock_back_go_at_once():
    reorder = buffer()
    push(reorder, 10, 0.0)               # duplicate of the last written
    assert drain(reorder, 0.0) == ["#10"]
    push(reorder, 8, 0.0)                # late
    assert drain(reorder, 0.0) == ["#8"]
    push(reorder, 11, 0.0, at=ts(5))     # the next counter with an older time: the clock moved back
    assert drain(reorder, 0.0) == ["#11"]


def test_late_message_does_not_move_the_lane_back():
    reorder = buffer()
    push(reorder, 8, 0.0)
    drain(reorder, 0.0)
    push(reorder, 11, 0.0)
    assert drain(reorder, 0.0) == ["#11"]  # still next in line after #10


# ----------------------------------------------------------------------------- holes


def test_hole_filled_in_time_goes_in_order():
    reorder = buffer()
    push(reorder, 12, 0.0)
    assert drain(reorder, 0.0) == []
    push(reorder, 11, 0.5)
    assert drain(reorder, 0.5) == ["#11", "#12"]


def test_hole_not_filled_goes_at_the_deadline():
    reorder = buffer()
    push(reorder, 12, 0.2)
    assert reorder.wake_at(H) == 1.7
    assert drain(reorder, 1.69) == []
    assert drain(reorder, 1.7) == ["#12"]


def test_later_arrivals_do_not_move_the_deadline():
    reorder = buffer()
    push(reorder, 13, 0.0)
    push(reorder, 14, 1.0)
    assert reorder.wake_at(H) == 1.5
    assert drain(reorder, 1.49) == []
    assert drain(reorder, 1.5) == ["#13", "#14"]


def test_deadline_counts_from_the_oldest_held_message():
    reorder = buffer()
    push(reorder, 14, 0.0)  # arrives first
    push(reorder, 13, 1.0)  # #11 and #12 are still missing
    assert drain(reorder, 1.5) == ["#13", "#14"]


def test_busy_worker_lets_a_late_predecessor_slot_in():
    reorder = buffer()
    push(reorder, 12, 0.0)
    push(reorder, 11, 5.0)  # the worker was busy and did not take anything until now
    assert drain(reorder, 5.0) == ["#11", "#12"]


def test_predecessor_after_the_deadline_still_slots_in_while_the_worker_is_busy():
    reorder = buffer(last=12)
    push(reorder, 16, 0.0)
    push(reorder, 13, 1.4)
    push(reorder, 14, 1.4)
    assert reorder.take(H, 1.4) == "#13"  # the worker writes #13, then #14, and is busy until 1.6
    assert reorder.take(H, 1.45) == "#14"
    push(reorder, 15, 1.55)               # after #16's deadline, but #16 has not been taken yet
    assert drain(reorder, 1.6) == ["#15", "#16"]


def test_predecessor_after_the_later_one_was_taken_is_late():
    reorder = buffer()
    push(reorder, 12, 0.0)
    assert drain(reorder, 1.5) == ["#12"]
    push(reorder, 11, 2.0)
    assert drain(reorder, 2.0) == ["#11"]  # passes straight through; the repository writes time series only


def test_lane_that_empties_has_no_timer():
    reorder = buffer()
    push(reorder, 12, 0.0)
    assert reorder.wake_at(H) == 1.5
    push(reorder, 11, 0.5)
    drain(reorder, 0.5)
    assert reorder.wake_at(H) is None


# ----------------------------------------------------------------------------- bookkeeping


def test_no_timer_without_a_hole():
    reorder = buffer()
    push(reorder, 11, 0.0)
    assert reorder.wake_at(H) is None
    assert reorder.wake_at("habitat_09") is None


def test_habitats_are_independent():
    reorder = buffer()
    reorder.seed("habitat_02", LastSeen(40, ts(40)))
    push(reorder, 12, 0.0)                         # habitat_01 waits for #11
    push(reorder, 41, 0.0, habitat="habitat_02")
    assert drain(reorder, 0.0) == []
    assert drain(reorder, 0.0, habitat="habitat_02") == ["#41"]


def test_seed_decides_the_first_message():
    reorder = buffer(last=20)
    push(reorder, 21, 0.0)
    push(reorder, 23, 0.0)
    assert drain(reorder, 0.0) == ["#21"]  # #23 waits for #22
    assert reorder.knows(H) and not reorder.knows("habitat_09")


def test_pending_and_forget():
    reorder = buffer()
    push(reorder, 13, 0.0)
    push(reorder, 12, 0.0)
    assert reorder.pending(H) == 2
    assert reorder.forget(H) == ["#12", "#13"]
    assert (reorder.pending(H), reorder.knows(H), reorder.forget(H)) == (0, False, [])
