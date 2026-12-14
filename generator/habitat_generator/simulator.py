"""Simulated habitat state that evolves over time and renders telemetry payloads."""
from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass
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
TETHER_SLOT_COUNT = 3
UNASSIGNED_TETHER = -1
UNLINKED_CRAFT = "Stub"
MAX_TETHER_REF = 999
MAX_CRAFTS = 3
ISRAEL = ZoneInfo("Asia/Jerusalem")
MAX_CAMPAIGN_HISTORY = 3


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def epoch_ms(moment: datetime) -> int:
    return int(moment.timestamp() * 1000)


def wall_time(moment: datetime, zone: tzinfo, timespec: str) -> str:
    """Render like the source system: local wall time in `zone` without an offset."""
    return moment.astimezone(zone).replace(tzinfo=None).isoformat(timespec=timespec)


@dataclass
class Landmark:
    name: str
    engaged: int


@dataclass
class Tether:
    ref: int
    aux: int
    type: int


@dataclass
class Craft:
    craft_class: str
    hull_id: int
    module_id: int
    tether_label: str
    lat: float
    lon: float
    roll: float


@dataclass
class HabitatState:
    campaigns: list[dict[str, Any]]
    bands: dict[int, str]
    active_band: int
    landmarks: dict[int, Landmark]
    tethers: list[Tether]
    interest_center: dict[str, Any]
    craft: list[Craft]
    habitat_up: int = 1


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
            self._release_tether,
            self._retune_tether,
            self._move_tether,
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
        first_campaign_id = rng.randint(1000, 3000)
        landmark_names = rng.sample(LANDMARK_NAMES, k=3)
        return HabitatState(
            campaigns=[self._new_campaign(first_campaign_id, now)],
            bands={1: BAND_NAMES[0], 2: BAND_NAMES[1], 3: BAND_NAMES[2]},
            active_band=1,
            landmarks={self._new_id(): Landmark(name, 0) for name in landmark_names},
            tethers=[Tether(UNASSIGNED_TETHER, 0, 0) for _ in range(TETHER_SLOT_COUNT)],
            interest_center=self._new_interest_center(now),
            craft=[
                Craft(
                    craft_class=rng.choice(CRAFT_CLASSES),
                    hull_id=hull_id,
                    module_id=0,
                    tether_label=UNLINKED_CRAFT,
                    lat=rng.uniform(-60, 60),
                    lon=rng.uniform(-180, 180),
                    roll=rng.uniform(-3, 3),
                )
                for hull_id in sorted(rng.sample(range(1, 100), k=rng.randint(1, MAX_CRAFTS)))
            ],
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

    # -------------------------------------------------------------- mutations

    def _start_new_campaign(self, now: datetime) -> None:
        campaigns = self._state.campaigns
        next_id = max(c["id"] for c in campaigns) + 1
        campaigns.append(self._new_campaign(next_id, now))
        del campaigns[:-MAX_CAMPAIGN_HISTORY]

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

    # Tethers: -1 slots are dummies. Assigning one gives the tether and one craft the same
    # number (TetherRef == craft Tether); the list grows, shrinks and reorders over time.

    def _assigned_tethers(self) -> list[Tether]:
        return [t for t in self._state.tethers if t.ref != UNASSIGNED_TETHER]

    def _craft_linked_to(self, ref: int) -> Craft | None:
        label = str(ref)
        return next((c for c in self._state.craft if c.tether_label == label), None)

    def _assign_tether(self, _now: datetime) -> None:
        unlinked = [c for c in self._state.craft if c.tether_label == UNLINKED_CRAFT]
        if not unlinked:
            return
        used = {t.ref for t in self._assigned_tethers()}
        ref = self._rng.choice([r for r in range(1, MAX_TETHER_REF + 1) if r not in used])
        tether = Tether(ref, self._rng.randint(0, 3), self._rng.randint(1, 4))
        tethers = self._state.tethers
        dummies = [i for i, t in enumerate(tethers) if t.ref == UNASSIGNED_TETHER]
        if dummies and self._rng.random() < 0.7:
            tethers[self._rng.choice(dummies)] = tether
        else:
            tethers.insert(self._rng.randint(0, len(tethers)), tether)
        self._rng.choice(unlinked).tether_label = str(ref)

    def _release_tether(self, _now: datetime) -> None:
        assigned = self._assigned_tethers()
        if not assigned:
            return
        tether = self._rng.choice(assigned)
        craft = self._craft_linked_to(tether.ref)
        if craft is not None:
            craft.tether_label = UNLINKED_CRAFT
        tethers = self._state.tethers
        if len(tethers) > 1 and self._rng.random() < 0.5:
            tethers.remove(tether)
        else:
            tether.ref, tether.aux, tether.type = UNASSIGNED_TETHER, 0, 0

    def _retune_tether(self, _now: datetime) -> None:
        assigned = self._assigned_tethers()
        if assigned:
            tether = self._rng.choice(assigned)
            tether.aux = self._rng.randint(0, 3)
            tether.type = self._rng.randint(1, 4)

    def _move_tether(self, _now: datetime) -> None:
        tethers = self._state.tethers
        if len(tethers) > 1:
            tether = tethers.pop(self._rng.randrange(len(tethers)))
            tethers.insert(self._rng.randint(0, len(tethers)), tether)

    def _move_interest_center(self, now: datetime) -> None:
        self._state.interest_center = self._new_interest_center(now)

    def _toggle_habitat_up(self, _now: datetime) -> None:
        self._state.habitat_up = 1 - self._state.habitat_up

    def _drift_craft(self) -> None:
        for craft in self._state.craft:
            craft.lat += self._rng.uniform(-0.001, 0.001)
            craft.lon += self._rng.uniform(-0.001, 0.001)
            craft.roll = self._rng.uniform(-3, 3)

    # -------------------------------------------------------------- rendering

    def _render(self, now: datetime) -> Payload:
        """Build a fresh payload; it shares no objects with the mutable state."""
        state = self._state
        captured_at = now + timedelta(milliseconds=self._rng.randint(200, 8000))
        return {
            "status": "success",
            "timestamp": wall_time(now, self._zone, "microseconds"),
            "counter": self._counter,
            "data": {
                "active_band": state.active_band,
                "available_bands": [
                    {"id": band_id, "name": name} for band_id, name in state.bands.items()
                ],
                "sifters": {"TIDE": self._rng.randint(0, 1), "PLUME": self._rng.randint(0, 1)},
                "suite_path": "code\\seafloor_main",
                "suite_version": "12_12_0.txt",
                "campaigns": [dict(campaign) for campaign in state.campaigns],
                "craft": [
                    {
                        "CraftClass": craft.craft_class,
                        "HullId": craft.hull_id,
                        "Tether": craft.tether_label,
                        "lat": craft.lat,
                        "long": craft.lon,
                        "Roll": craft.roll,
                        "ModuleId": craft.module_id,
                    }
                    for craft in state.craft
                ],
                "habitat_up": state.habitat_up,
                "tethers": [
                    {"TetherRef": t.ref, "aux": t.aux, "TetherType": t.type}
                    for t in state.tethers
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
            "captured_at": wall_time(captured_at, self._zone, "milliseconds"),
        }
