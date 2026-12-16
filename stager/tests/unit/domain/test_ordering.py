"""Ordering tests: every verdict, and the facts reported with an in-order message.
The last message processed is #10 at 16:55:49 Israel time (14:55:49 UTC)."""
from datetime import datetime, timedelta, timezone

import pytest

from stager.domain import LastSeen, Position, Verdict, classify

T = datetime(2026, 12, 15, 14, 55, 49, tzinfo=timezone.utc)
LAST = LastSeen(counter=10, ts=T)
STALE_AFTER = timedelta(seconds=30)


def seconds(n: float) -> datetime:
    """The time `n` seconds after the last message (negative: before it)."""
    return T + timedelta(seconds=n)


def check(counter: int, ts: datetime, last: LastSeen | None = LAST) -> Position:
    return classify(last, counter, ts, STALE_AFTER)


# ----------------------------------------------------------------------------- verdicts


def test_first_message_of_a_habitat():
    assert check(9, T, last=None) == Position(Verdict.FIRST)


def test_next_message():
    assert check(11, seconds(5)) == Position(Verdict.IN_ORDER)


def test_same_message_again_is_a_duplicate():
    assert check(10, T) == Position(Verdict.DUPLICATE)


def test_clock_moved_back_but_counter_is_next():
    assert check(11, seconds(-3600)) == Position(Verdict.CLOCK_BACK)  # the repeated DST hour


def test_same_time_next_counter_counts_as_clock_back():
    assert check(11, T) == Position(Verdict.CLOCK_BACK)


@pytest.mark.parametrize("counter", [8, 9, 10, 12])
def test_older_message_is_late(counter):
    assert check(counter, seconds(-5)) == Position(Verdict.LATE)


def test_same_time_other_counter_is_late():
    assert check(7, T) == Position(Verdict.LATE)


# ----------------------------------------------------------------------------- facts on an in-order message


def test_counter_jump_reports_lost_messages():
    assert check(13, seconds(15)).lost == 2  # #11 and #12 never arrived


@pytest.mark.parametrize("counter", [1, 10])
def test_counter_not_moving_forward_is_a_reset(counter):
    position = check(counter, seconds(5))
    assert (position.verdict, position.counter_reset, position.lost) == (Verdict.IN_ORDER, True, 0)


def test_long_gap_is_reported():
    assert check(11, seconds(66)).silent_for == timedelta(seconds=66)


def test_gap_at_the_limit_is_not_silence():
    assert check(11, seconds(30)).silent_for is None


def test_all_facts_together():
    assert check(14, seconds(40)) == Position(
        Verdict.IN_ORDER, lost=3, counter_reset=False, silent_for=timedelta(seconds=40)
    )


# ----------------------------------------------------------------------------- which verdicts move state


@pytest.mark.parametrize(
    ("verdict", "moves"),
    [
        (Verdict.FIRST, True),
        (Verdict.IN_ORDER, True),
        (Verdict.CLOCK_BACK, True),
        (Verdict.DUPLICATE, False),
        (Verdict.LATE, False),
    ],
)
def test_only_new_messages_move_state(verdict, moves):
    assert verdict.moves_state is moves
