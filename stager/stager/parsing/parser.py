"""Parse one Kafka message (key + JSON value) into a `Snapshot`, or reject it.

The parser is pure: no database, Kafka or cache. A rejected message raises `InvalidMessage`
with a reason; the consumer sends it to the dead-letter topic and moves on.
"""
from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterable
from datetime import timezone
from types import MappingProxyType
from typing import Any

from pydantic import ValidationError

from stager.domain import (
    ActiveBand,
    Campaign,
    CraftRow,
    EventState,
    HabitatRow,
    InterestCenter,
    Landmark,
    Snapshot,
    TetherRow,
)
from stager.parsing.messages import RawCraft, RawData, RawInterestCenter, RawMessage
from stager.parsing.timeparse import parse_captured_at, parse_event_time

UNASSIGNED_TETHER = -1
PLACEHOLDER_CRAFT_TETHERS = {-1, "-1", "Stub"}  # a slot's placeholder craft (no link)
MAX_REASON_ERRORS = 3


class InvalidMessage(ValueError):
    """The message cannot be ingested; `reason` says why."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def parse_message(key: bytes | str | None, value: bytes | str) -> Snapshot:
    raw_json = _decode(value)
    message = _validate(_load_json(raw_json))
    _check_key(key, message.target_habitat)
    data = message.data
    _check_unique_ids(data)
    crafts, tethers = _slots(data)

    try:
        sent_at = parse_event_time(message.timestamp)
    except ValueError as error:
        raise InvalidMessage(f"timestamp: {error}") from None

    return Snapshot(
        habitat_id=message.target_habitat,
        counter=message.counter,
        recorded_ts=sent_at.astimezone(timezone.utc),
        habitat=HabitatRow(
            captured_at=parse_captured_at(message.captured_at, sent_at.tzinfo),
            status=message.status,
            active_band=data.active_band,
            habitat_up=data.habitat_up,
            stale_flag=message.stale_flag,
            sifter_tide=data.sifters.tide if data.sifters else None,
            sifter_plume=data.sifters.plume if data.sifters else None,
            stuff_to_be_send=data.filters.stuff_to_be_send if data.filters else None,
            more_stuf_to_be_send=data.filters.more_stuf_to_be_send if data.filters else None,
            suite_path=data.suite_path,
            suite_version=data.suite_version,
        ),
        crafts=crafts,
        tethers=tethers,
        state=_event_state(data),
        raw_json=raw_json,
    )


# ----------------------------------------------------------------------------- validation


def _decode(value: bytes | str) -> str:
    if isinstance(value, str):
        return value
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidMessage("not valid UTF-8") from None


def _load_json(text: str) -> dict[str, Any]:
    try:
        payload = json.loads(text)
    except ValueError:
        raise InvalidMessage("not valid JSON") from None
    if not isinstance(payload, dict):
        raise InvalidMessage("JSON is not an object")
    return payload


def _validate(payload: dict[str, Any]) -> RawMessage:
    try:
        return RawMessage.model_validate(payload)
    except ValidationError as error:
        problems = [
            f"{'.'.join(str(part) for part in issue['loc'])}: {issue['msg']}"
            for issue in error.errors()[:MAX_REASON_ERRORS]
        ]
        raise InvalidMessage("; ".join(problems)) from None


def _check_key(key: bytes | str | None, habitat_id: str) -> None:
    if isinstance(key, bytes):
        key = key.decode("utf-8", errors="replace")
    if key != habitat_id:
        raise InvalidMessage(f"Kafka key {key!r} does not match target_habitat {habitat_id!r}")


def _duplicates(values: Iterable[Any]) -> list[Any]:
    return sorted(value for value, count in Counter(values).items() if count > 1)


def _check_unique_ids(data: RawData) -> None:
    checks = {
        "band id": (band.id for band in data.available_bands),
        "landmark id": (landmark.id for landmark in data.landmarks),
        "TetherRef": (t.ref for t in data.tethers if t.ref != UNASSIGNED_TETHER),
        "craft (HullId, ModuleId)": (
            (c.hull_id, c.module_id) for c in data.craft if not _is_placeholder(c)
        ),
    }
    for name, values in checks.items():
        repeated = _duplicates(values)
        if repeated:
            raise InvalidMessage(f"duplicate {name}: {repeated}")


def _is_placeholder(craft: RawCraft) -> bool:
    return craft.tether in PLACEHOLDER_CRAFT_TETHERS


# ----------------------------------------------------------------------------- slots


def _slots(data: RawData) -> tuple[tuple[CraftRow, ...], tuple[TetherRow, ...]]:
    """tethers[i] and craft[i] are one slot: empty, assigned (placeholder craft) or linked."""
    if len(data.tethers) != len(data.craft):
        raise InvalidMessage(
            f"tethers ({len(data.tethers)}) and craft ({len(data.craft)}) differ in length"
        )
    crafts: list[CraftRow] = []
    tethers: list[TetherRow] = []
    for index, (tether, craft) in enumerate(zip(data.tethers, data.craft, strict=True)):
        if tether.ref != UNASSIGNED_TETHER:
            tethers.append(TetherRow(tether.ref, index, tether.aux, tether.type))
        if _is_placeholder(craft):
            continue
        if tether.ref == UNASSIGNED_TETHER or str(craft.tether) != str(tether.ref):
            raise InvalidMessage(
                f"slot {index}: craft Tether {craft.tether!r} does not match TetherRef {tether.ref}"
            )
        crafts.append(_craft_row(craft))
    return tuple(crafts), tuple(tethers)


def _craft_row(craft: RawCraft) -> CraftRow:
    return CraftRow(
        hull_id=craft.hull_id,
        module_id=craft.module_id,
        craft_class=craft.craft_class,
        tether_label=str(craft.tether),
        lat=craft.lat,
        lon=craft.lon,
        roll=craft.roll,
    )


# ----------------------------------------------------------------------------- event state


def _event_state(data: RawData) -> EventState:
    return EventState(
        campaign=_current_campaign(data),
        interest_center=_interest_center(data.interest_center),
        active_band=_active_band(data),
        landmarks=MappingProxyType(
            {lm.id: Landmark(lm.name) for lm in data.landmarks if lm.engaged}  # inactive ones are not stored
        ),
    )


def _current_campaign(data: RawData) -> Campaign | None:
    """Producers send only the current campaign; if several arrive, the highest id is current."""
    if not data.campaigns:
        return None
    current = max(data.campaigns, key=lambda campaign: campaign.id)
    return Campaign(current.id, current.name, current.start_epoch)


def _active_band(data: RawData) -> ActiveBand | None:
    if data.active_band is None:
        return None
    names = {band.id: band.name for band in data.available_bands}
    return ActiveBand(data.active_band, names.get(data.active_band))


def _interest_center(center: RawInterestCenter | None) -> InterestCenter | None:
    if center is None:
        return None
    return InterestCenter(center.id, center.name, center.lat, center.lon, center.alt, center.time)
