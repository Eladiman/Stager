from datetime import datetime, timedelta, timezone

import pytest

from stager.parsing.timeparse import parse_captured_at, parse_event_time

ISRAEL_WINTER = timezone(timedelta(hours=2))


def test_event_time_keeps_its_offset_and_converts_exactly():
    moment = parse_event_time("2026-12-15T16:39:25.685997+02:00")
    assert moment.utcoffset() == timedelta(hours=2)
    assert moment.astimezone(timezone.utc) == datetime(2026, 12, 15, 14, 39, 25, 685997, tzinfo=timezone.utc)


def test_repeated_summer_time_hour_gives_two_moments():
    first = parse_event_time("2026-10-25T01:30:00+03:00")
    second = parse_event_time("2026-10-25T01:30:00+02:00")
    assert second - first == timedelta(hours=1)


@pytest.mark.parametrize("text", ["2026-12-15T16:39:25.685997", "yesterday", ""])
def test_event_time_without_offset_or_unreadable_is_rejected(text):
    with pytest.raises(ValueError):
        parse_event_time(text)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-11-19T13:13:37.1337+02:00", datetime(2026, 11, 19, 11, 13, 37, 133700, tzinfo=timezone.utc)),
        ("2026-11-19T13:13:37:1337+02:00", datetime(2026, 11, 19, 11, 13, 37, 133700, tzinfo=timezone.utc)),
        # no offset: read in the timestamp's offset
        ("2026-11-19T13:13:37:1337", datetime(2026, 11, 19, 11, 13, 37, 133700, tzinfo=timezone.utc)),
        ("2026-11-19T13:13:37.000", datetime(2026, 11, 19, 11, 13, 37, tzinfo=timezone.utc)),
    ],
)
def test_captured_at_formats(text, expected):
    assert parse_captured_at(text, ISRAEL_WINTER) == expected


@pytest.mark.parametrize("text", [None, "", "not a time", "2026-13-45T99:00:00"])
def test_unreadable_captured_at_is_none(text):
    assert parse_captured_at(text, ISRAEL_WINTER) is None
