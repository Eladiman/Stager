"""The event-driven rules: compare what is open with what a new message says, and list the changes.

Pure: no database, cache or clock. The caller supplies both states — the open state (from the cache)
and the new state (from the parser) — and turns the changes into SQL at the message's time.
"""
from __future__ import annotations

from collections.abc import Hashable, Iterator, Mapping
from dataclasses import dataclass
from enum import Enum
from types import MappingProxyType

from stager.domain.snapshot import EventState


class Entity(Enum):
    """What an interval describes. Which table stores it is the persistence layer's business."""

    CAMPAIGN = "campaign"
    INTEREST_CENTER = "interest_center"
    ACTIVE_BAND = "active_band"
    LANDMARK = "landmark"


ONLY: Hashable = "only"  # the key of a one-per-habitat entity (campaign, interest center, active band)


@dataclass(frozen=True)
class Close:
    """End the open interval of `key`."""

    entity: Entity
    key: Hashable


@dataclass(frozen=True)
class Open:
    """Start a new interval of `key` holding `value`."""

    entity: Entity
    key: Hashable
    value: object


Change = Close | Open

NOTHING_OPEN = EventState(
    campaign=None,
    interest_center=None,
    active_band=None,
    landmarks=MappingProxyType({}),
)  # a habitat never seen, or one just closed as stale: the next message opens everything


@dataclass(frozen=True)
class OpenState:
    """What is open for a habitat, as of the database's `state_version`."""

    version: int
    state: EventState


def diff_state(old: EventState, new: EventState) -> tuple[Change, ...]:
    """The changes from `old` to `new`: every Close first, then every Open.

    Closing first matters: the database allows one open interval per key, so a changed key
    must be closed before its new interval is opened.
    """
    closes: list[Close] = []
    opens: list[Open] = []
    for entity, before, after in _entities(old, new):
        to_close, to_open = diff_keyed(before, after)
        closes.extend(Close(entity, key) for key in to_close)
        opens.extend(Open(entity, key, after[key]) for key in to_open)
    return (*closes, *opens)


def diff_keyed(old: Mapping, new: Mapping) -> tuple[list, list]:
    """Keys to close (removed or changed) and keys to open (added or changed), each sorted.

    added -> open · removed -> close · changed value -> close and open · unchanged -> nothing
    """
    changed = {key for key in old.keys() & new.keys() if old[key] != new[key]}
    to_close = (old.keys() - new.keys()) | changed
    to_open = (new.keys() - old.keys()) | changed
    return sorted(to_close), sorted(to_open)


def _entities(old: EventState, new: EventState) -> Iterator[tuple[Entity, Mapping, Mapping]]:
    """Each entity as a pair of mappings, so one rule (`diff_keyed`) serves all four."""
    yield Entity.CAMPAIGN, _single(old.campaign), _single(new.campaign)
    yield Entity.INTEREST_CENTER, _single(old.interest_center), _single(new.interest_center)
    yield Entity.ACTIVE_BAND, _single(old.active_band), _single(new.active_band)
    yield Entity.LANDMARK, old.landmarks, new.landmarks


def _single(value: object | None) -> Mapping:
    """A one-per-habitat entity as a mapping: `{}` when there is none, else `{ONLY: value}`."""
    return {} if value is None else {ONLY: value}
