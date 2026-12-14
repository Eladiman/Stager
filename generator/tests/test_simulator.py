import random
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from habitat_generator.simulator import UNASSIGNED_TETHER, UNLINKED_CRAFT, HabitatSimulator

ISRAEL = ZoneInfo("Asia/Jerusalem")


class FakeClock:
    def __init__(self) -> None:
        self.now = datetime(2026, 11, 19, 13, 13, 29, 103036, tzinfo=timezone.utc)

    def __call__(self) -> datetime:
        current = self.now
        self.now += timedelta(seconds=5)
        return current


def make_simulator(probability: float = 0.0, seed: int = 7) -> HabitatSimulator:
    return HabitatSimulator("habitat_05", random.Random(seed), probability, FakeClock())


def test_payload_has_expected_shape():
    fixed = datetime(2026, 11, 19, 13, 13, 29, 103036, tzinfo=timezone.utc)
    simulator = HabitatSimulator("habitat_05", random.Random(7), 0.0, lambda: fixed)
    payload = simulator.next_payload()

    assert payload["status"] == "success"
    assert payload["target_habitat"] == "habitat_05"
    assert payload["stale_flag"] is False
    # 13:13 UTC in November is 15:13 in Israel (UTC+2)
    assert payload["timestamp"] == "2026-11-19T15:13:29.103036"
    local = fixed.astimezone(ISRAEL).replace(tzinfo=None)
    assert datetime.fromisoformat(payload["captured_at"]) > local
    assert set(payload["data"]) == {
        "active_band", "available_bands", "sifters", "suite_path", "suite_version",
        "campaigns", "craft", "habitat_up", "tethers", "interest_center",
        "filters", "landmarks",
    }
    assert [t["TetherRef"] for t in payload["data"]["tethers"]] == [UNASSIGNED_TETHER] * 3
    assert {"lat", "long", "HullId", "ModuleId"} <= set(payload["data"]["craft"][0])
    assert {craft["Tether"] for craft in payload["data"]["craft"]} == {UNLINKED_CRAFT}


def test_counter_increments_per_message():
    simulator = make_simulator()
    counters = [simulator.next_payload()["counter"] for _ in range(5)]
    assert counters == [1, 2, 3, 4, 5]


def test_no_state_change_keeps_entities_identical():
    simulator = make_simulator(probability=0.0)
    first, second = simulator.next_payload(), simulator.next_payload()
    for key in ("campaigns", "available_bands", "landmarks", "tethers", "interest_center"):
        assert first["data"][key] == second["data"][key]


def test_state_changes_keep_invariants():
    simulator = make_simulator(probability=1.0)
    last_campaign_id = 0
    for _ in range(300):
        data = simulator.next_payload()["data"]
        band_ids = {band["id"] for band in data["available_bands"]}
        assert data["active_band"] in band_ids
        assert data["landmarks"]
        current_campaign = max(c["id"] for c in data["campaigns"])
        assert current_campaign >= last_campaign_id
        last_campaign_id = current_campaign


def test_payload_is_a_snapshot_not_a_live_view():
    simulator = make_simulator(probability=1.0)
    first = simulator.next_payload()
    frozen = repr(first)
    for _ in range(50):
        simulator.next_payload()
    assert repr(first) == frozen


def test_same_seed_gives_same_stream():
    first, second = make_simulator(0.5, seed=1), make_simulator(0.5, seed=1)
    assert [first.next_payload() for _ in range(20)] == [second.next_payload() for _ in range(20)]


def test_summer_timestamps_use_israel_daylight_time():
    july = datetime(2026, 7, 1, 9, 0, 0, tzinfo=timezone.utc)
    payload = HabitatSimulator("habitat_05", random.Random(7), 0.0, lambda: july).next_payload()
    assert payload["timestamp"] == "2026-07-01T12:00:00.000000"  # UTC+3


def test_timestamp_zone_is_configurable():
    fixed = datetime(2026, 11, 19, 13, 13, 29, tzinfo=timezone.utc)
    simulator = HabitatSimulator("habitat_05", random.Random(7), 0.0, lambda: fixed, timezone.utc)
    assert simulator.next_payload()["timestamp"] == "2026-11-19T13:13:29.000000"


def test_craft_ids_are_unique():
    for seed in range(20):
        craft = make_simulator(seed=seed).next_payload()["data"]["craft"]
        hull_ids = [c["HullId"] for c in craft]
        assert len(hull_ids) == len(set(hull_ids))


def test_tethers_and_crafts_stay_linked():
    simulator = make_simulator(probability=1.0)
    for _ in range(500):
        data = simulator.next_payload()["data"]
        tethers, craft = data["tethers"], data["craft"]
        assert tethers
        refs = [t["TetherRef"] for t in tethers if t["TetherRef"] != UNASSIGNED_TETHER]
        labels = [c["Tether"] for c in craft if c["Tether"] != UNLINKED_CRAFT]
        assert len(refs) == len(set(refs)), "real tether refs are unique"
        assert sorted(map(str, refs)) == sorted(labels), "each real tether has exactly one craft"
        for dummy in (t for t in tethers if t["TetherRef"] == UNASSIGNED_TETHER):
            assert dummy == {"TetherRef": UNASSIGNED_TETHER, "aux": 0, "TetherType": 0}


def test_tether_list_is_dynamic():
    simulator = make_simulator(probability=1.0, seed=3)
    lengths, positions = set(), {}
    moved = False
    for _ in range(1000):
        tethers = simulator.next_payload()["data"]["tethers"]
        lengths.add(len(tethers))
        for index, tether in enumerate(tethers):
            ref = tether["TetherRef"]
            if ref == UNASSIGNED_TETHER:
                continue
            moved |= positions.get(ref, index) != index
            positions[ref] = index
    assert len(lengths) > 1, "tethers are added and removed"
    assert moved, "a real tether changes position"