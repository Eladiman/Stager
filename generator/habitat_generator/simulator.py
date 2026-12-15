"""Simulated habitat state that evolves over time and renders telemetry payloads."""
from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Any
from zoneinfo import ZoneInfo

Payload = dict[str, Any]
Clock = Callable[[], datetime]

CAMPAIGN_NAMES = (
    "mission_atlantic_sea",
    "mission_pacific_trench",
    "mission_coral_survey",
    "mission_kelp_mapping",
    "mission_vent_sampling",
)
BAND_NAMES = ("noam", "elad", "michel", "yael", "dana", "omer", "tal")
LANDMARK_NAMES = (
    "orcas_to_be found",
    "dolphins",
    "sharks",
    "whales",
    "octopus_reef",
    "kelp_forest",
)
CRAFT_CLASSES = ("NARWAL", "MANTA", "ORCA")
DUMMY = -1  # unassigned tether (TetherRef) and placeholder craft (Tether)
INITIAL_SLOTS = 3
MIN_SLOTS, MAX_SLOTS = 1, 6
MAX_TETHER_REF = 999
ISRAEL = ZoneInfo("Asia/Jerusalem")

# A slot's placeholder craft, as the source system sends it (the CLAUDE.md sample).
DUMMY_CRAFT: Payload = {
    "CraftClass": "NARWAL",
    "HullId": 0,
    "Tether": DUMMY,
    "lat": 0,
    "long": 0,
    "Roll": 0,
    "ModuleId": 0,
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def epoch_ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def local_time(moment: datetime, zone: tzinfo, timespec: str) -> str:
    """Local time in `zone` with its UTC offset, e.g. 2026-12-15T16:39:25.685997+02:00.

    The offset makes the moment exact: no zone guessing, and the repeated hour when summer
    time ends is unambiguous (+03:00 the first time, +02:00 the second).
    """
    return moment.astimezone(zone).isoformat(timespec=timespec)


@dataclass
class Landmark:
    name: str
    engaged: int


@dataclass
class Craft:
    craft_class: str
    hull_id: int
    module_id: int
    lat: float
    lon: float
    roll: float


@dataclass
class Slot:
    """One position in the paired `tethers` / `craft` lists; the pair always moves together.

    empty:     ref == DUMMY, craft is None   -> TetherRef -1, placeholder craft
    assigned:  ref is real,  craft is None   -> TetherRef 900, placeholder craft
    linked:    ref is real,  craft is set    -> TetherRef 900, real craft with Tether 900
    """

    ref: int = DUMMY
    aux: int = 0
    type: int = 0
    craft: Craft | None = None

    @property
    def is_assigned(self) -> bool:
        return self.ref != DUMMY


@dataclass
class HabitatState:
    campaign: dict[str, Any]
    bands: dict[int, str]
    active_band: int
    landmarks: dict[int, Landmark]
    slots: list[Slot]
    interest_center: dict[str, Any]
    habitat_up: int = 1
    used_hull_ids: set[int] = field(default_factory=set)


class HabitatSimulator:
    """Holds one habitat's state, mutates it at random, and renders snapshots."""

    def __init__(
        self,
        habitat_id: str,
        rng: random.Random,
        state_change_probability: float,
        clock: Clock = utc_now,
        zone: tzinfo = ISRAEL,
    ) -> None:
        self._habitat_id = habitat_id
        self._zone = zone
        self._rng = rng
        self._state_change_probability = state_change_probability
        self._clock = clock
        self._counter = 0
        self._state = self._initial_state(clock())
        self._mutations: tuple[Callable[[datetime], None], ...] = (
            self._start_new_campaign,
            self._rename_band,
            self._add_band,
            self._remove_band,
            self._toggle_landmark,
            self._add_landmark,
            self._remove_landmark,
            self._assign_tether,
            self._link_craft,
            self._unlink_craft,
            self._release_tether,
            self._retune_tether,
            self._move_slot,
            self._add_slot,
            self._remove_slot,
            self._move_interest_center,
            self._toggle_habitat_up,
        )

    def next_payload(self) -> Payload:
        now = self._clock()
        self._counter += 1
        if self._rng.random() < self._state_change_probability:
            self._rng.choice(self._mutations)(now)
        self._drift_craft()
        return self._render(now)

    # ------------------------------------------------------------------ setup

    def _initial_state(self, now: datetime) -> HabitatState:
        rng = self._rng
        landmark_names = rng.sample(LANDMARK_NAMES, k=3)
        return HabitatState(
            campaign=self._new_campaign(rng.randint(1000, 3000), now),
            bands={1: BAND_NAMES[0], 2: BAND_NAMES[1], 3: BAND_NAMES[2]},
            active_band=1,
            landmarks={self._new_id(): Landmark(name, 0) for name in landmark_names},
            slots=[Slot() for _ in range(INITIAL_SLOTS)],
            interest_center=self._new_interest_center(now),
        )

    def _new_id(self) -> int:
        return self._rng.randint(100_000_000, 2_147_483_647)

    def _new_campaign(self, campaign_id: int, now: datetime) -> dict[str, Any]:
        return {
            "id": campaign_id,
            "startEpoch": epoch_ms(now),
            "name": self._rng.choice(CAMPAIGN_NAMES),
        }

    def _new_interest_center(self, now: datetime) -> dict[str, Any]:
        lat = round(self._rng.uniform(-60, 60), 7)
        lon = round(self._rng.uniform(-180, 180), 7)
        return {
            "name": f"Unknown ({lon},{lat})",
            "long": lon,
            "time": epoch_ms(now),
            "lat": lat,
            "alt": 0,
            "id": self._new_id(),
        }

    def _new_craft(self) -> Craft:
        used = self._state.used_hull_ids
        hull_id = self._rng.choice([h for h in range(1, 1000) if h not in used])
        used.add(hull_id)
        return Craft(
            craft_class=self._rng.choice(CRAFT_CLASSES),
            hull_id=hull_id,
            module_id=self._rng.randint(0, 3),
            lat=self._rng.uniform(-60, 60),
            lon=self._rng.uniform(-180, 180),
            roll=self._rng.uniform(-3, 3),
        )

    # -------------------------------------------------------------- mutations

    def _start_new_campaign(self, now: datetime) -> None:
        """Messages carry only the current campaign: a new one replaces it."""
        self._state.campaign = self._new_campaign(self._state.campaign["id"] + 1, now)

    def _rename_band(self, _now: datetime) -> None:
        band_id = self._rng.choice(list(self._state.bands))
        self._state.bands[band_id] = self._rng.choice(BAND_NAMES)

    def _add_band(self, _now: datetime) -> None:
        bands = self._state.bands
        bands[max(bands) + 1] = self._rng.choice(BAND_NAMES)

    def _remove_band(self, _now: datetime) -> None:
        bands = self._state.bands
        if len(bands) <= 1:
            return
        del bands[self._rng.choice(list(bands))]
        if self._state.active_band not in bands:
            self._state.active_band = min(bands)

    def _toggle_landmark(self, _now: datetime) -> None:
        landmark = self._rng.choice(list(self._state.landmarks.values()))
        landmark.engaged = 1 - landmark.engaged

    def _add_landmark(self, _now: datetime) -> None:
        self._state.landmarks[self._new_id()] = Landmark(self._rng.choice(LANDMARK_NAMES), 0)

    def _remove_landmark(self, _now: datetime) -> None:
        landmarks = self._state.landmarks
        if len(landmarks) <= 1:
            return
        del landmarks[self._rng.choice(list(landmarks))]

    # Slots: a tether is assigned a ref first; a craft can then link to it and appears in the
    # same slot with the same number. Pairs are added, removed and moved together.

    def _pick_slot(self, condition: Callable[[Slot], bool]) -> Slot | None:
        candidates = [slot for slot in self._state.slots if condition(slot)]
        return self._rng.choice(candidates) if candidates else None

    def _assign_tether(self, _now: datetime) -> None:
        slot = self._pick_slot(lambda s: not s.is_assigned)
        if slot is None:
            return
        used = {s.ref for s in self._state.slots if s.is_assigned}
        slot.ref = self._rng.choice([r for r in range(1, MAX_TETHER_REF + 1) if r not in used])
        slot.aux, slot.type = self._rng.randint(0, 3), self._rng.randint(1, 4)

    def _link_craft(self, _now: datetime) -> None:
        slot = self._pick_slot(lambda s: s.is_assigned and s.craft is None)
        if slot is not None:
            slot.craft = self._new_craft()

    def _unlink_craft(self, _now: datetime) -> None:
        slot = self._pick_slot(lambda s: s.craft is not None)
        if slot is not None:
            self._drop_craft(slot)

    def _release_tether(self, _now: datetime) -> None:
        slot = self._pick_slot(lambda s: s.is_assigned)
        if slot is not None:
            self._drop_craft(slot)
            slot.ref, slot.aux, slot.type = DUMMY, 0, 0

    def _retune_tether(self, _now: datetime) -> None:
        slot = self._pick_slot(lambda s: s.is_assigned)
        if slot is not None:
            slot.aux, slot.type = self._rng.randint(0, 3), self._rng.randint(1, 4)

    def _move_slot(self, _now: datetime) -> None:
        slots = self._state.slots
        if len(slots) > 1:
            slot = slots.pop(self._rng.randrange(len(slots)))
            slots.insert(self._rng.randint(0, len(slots)), slot)

    def _add_slot(self, _now: datetime) -> None:
        slots = self._state.slots
        if len(slots) < MAX_SLOTS:
            slots.insert(self._rng.randint(0, len(slots)), Slot())

    def _remove_slot(self, _now: datetime) -> None:
        slots = self._state.slots
        empty = [slot for slot in slots if not slot.is_assigned]
        if len(slots) > MIN_SLOTS and empty:
            slots.remove(self._rng.choice(empty))

    def _drop_craft(self, slot: Slot) -> None:
        if slot.craft is not None:
            self._state.used_hull_ids.discard(slot.craft.hull_id)
            slot.craft = None

    def _move_interest_center(self, now: datetime) -> None:
        self._state.interest_center = self._new_interest_center(now)

    def _toggle_habitat_up(self, _now: datetime) -> None:
        self._state.habitat_up = 1 - self._state.habitat_up

    def _drift_craft(self) -> None:
        for slot in self._state.slots:
            if slot.craft is not None:
                slot.craft.lat += self._rng.uniform(-0.001, 0.001)
                slot.craft.lon += self._rng.uniform(-0.001, 0.001)
                slot.craft.roll = self._rng.uniform(-3, 3)

    # -------------------------------------------------------------- rendering

    @staticmethod
    def _render_craft(slot: Slot) -> Payload:
        craft = slot.craft
        if craft is None:
            return dict(DUMMY_CRAFT)
        return {
            "CraftClass": craft.craft_class,
            "HullId": craft.hull_id,
            "Tether": slot.ref,
            "lat": craft.lat,
            "long": craft.lon,
            "Roll": craft.roll,
            "ModuleId": craft.module_id,
        }

    def _render(self, now: datetime) -> Payload:
        """Build a fresh payload; it shares no objects with the mutable state."""
        state = self._state
        captured_at = now + timedelta(milliseconds=self._rng.randint(200, 8000))
        return {
            "status": "success",
            "timestamp": local_time(now, self._zone, "microseconds"),
            "counter": self._counter,
            "data": {
                "active_band": state.active_band,
                "available_bands": [
                    {"id": band_id, "name": name} for band_id, name in state.bands.items()
                ],
                "sifters": {"TIDE": self._rng.randint(0, 1), "PLUME": self._rng.randint(0, 1)},
                "suite_path": "code\\seafloor_main",
                "suite_version": "12_12_0.txt",
                "campaigns": [dict(state.campaign)],
                "craft": [self._render_craft(slot) for slot in state.slots],
                "habitat_up": state.habitat_up,
                "tethers": [
                    {"TetherRef": slot.ref, "aux": slot.aux, "TetherType": slot.type}
                    for slot in state.slots
                ],
                "interest_center": dict(state.interest_center),
                "filters": {
                    "stuff_to_be_send": self._rng.randint(0, 1),
                    "more_stuf_to_be_send": self._rng.randint(0, 1),
                },
                "landmarks": [
                    {"id": landmark_id, "name": lm.name, "engaged": lm.engaged}
                    for landmark_id, lm in state.landmarks.items()
                ],
            },
            "target_habitat": self._habitat_id,
            "stale_flag": False,
            "captured_at": local_time(captured_at, self._zone, "milliseconds"),
        }
