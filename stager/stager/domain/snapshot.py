"""The domain model: one parsed habitat message, in our names (which match the database columns).

Everything is immutable: a `Snapshot` is a fact about one moment. Mappings are read-only views,
so even the dicts inside a frozen dataclass cannot be changed after parsing.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class Campaign:
    campaign_id: int
    campaign_name: str
    start_epoch: int


@dataclass(frozen=True)
class InterestCenter:
    interest_id: int
    interest_name: str | None
    lat: float
    lon: float
    alt: float | None
    center_time: int | None


@dataclass(frozen=True)
class ActiveBand:
    band_id: int
    band_name: str | None  # None: the message names no band with this id


@dataclass(frozen=True)
class Landmark:
    landmark_name: str


@dataclass(frozen=True)
class EventState:
    """The habitat's current state for the event-driven tables, compared with open intervals."""

    campaign: Campaign | None
    interest_center: InterestCenter | None
    active_band: ActiveBand | None
    landmarks: Mapping[int, Landmark]  # landmark_id -> landmark, active ones only


@dataclass(frozen=True)
class HabitatRow:
    """One `habitat_telemetry` row (recorded_ts and habitat_id are on the Snapshot)."""

    captured_at: datetime | None
    status: str | None
    active_band: int | None
    habitat_up: int | None
    stale_flag: bool | None
    sifter_tide: int | None
    sifter_plume: int | None
    stuff_to_be_send: int | None
    more_stuf_to_be_send: int | None
    suite_path: str | None
    suite_version: str | None


@dataclass(frozen=True)
class CraftRow:
    """A real (linked) craft; placeholder crafts are not stored."""

    hull_id: int
    module_id: int
    craft_class: str
    tether_label: str
    lat: float
    lon: float
    roll: float | None


@dataclass(frozen=True)
class TetherRow:
    """A real tether (TetherRef != -1), linked to a craft or not."""

    tether_ref: int
    slot_index: int
    aux: int
    tether_type: int


@dataclass(frozen=True)
class Snapshot:
    habitat_id: str
    counter: int
    recorded_ts: datetime  # the message `timestamp`, in UTC
    habitat: HabitatRow
    crafts: tuple[CraftRow, ...]
    tethers: tuple[TetherRow, ...]
    state: EventState
    raw_json: str  # the message exactly as received, for root_snapshots (a str is immutable)
