import random
from datetime import datetime, timedelta, timezone

from habitat_generator.simulator import DUMMY, DUMMY_CRAFT, HabitatSimulator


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
    assert payload["timestamp"] == "2026-11-19T15:13:29.103036+02:00"
    assert datetime.fromisoformat(payload["captured_at"]) > fixed
    assert set(payload["data"]) == {
        "active_band", "available_bands", "sifters", "suite_path", "suite_version",
        "campaigns", "craft", "habitat_up", "tethers", "interest_center",
        "filters", "landmarks",
    }
    assert [t["TetherRef"] for t in payload["data"]["tethers"]] == [DUMMY] * 3
    assert payload["data"]["craft"] == [DUMMY_CRAFT] * 3
    assert len(payload["data"]["campaigns"]) == 1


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
        assert len(data["campaigns"]) == 1, "only the current campaign is sent"
        current_campaign = data["campaigns"][0]["id"]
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
    assert payload["timestamp"] == "2026-07-01T12:00:00.000000+03:00"


def test_timestamp_zone_is_configurable():
    fixed = datetime(2026, 11, 19, 13, 13, 29, tzinfo=timezone.utc)
    simulator = HabitatSimulator("habitat_05", random.Random(7), 0.0, lambda: fixed, timezone.utc)
    assert simulator.next_payload()["timestamp"] == "2026-11-19T13:13:29.000000+00:00"


def run_slots(seed: int, messages: int):
    simulator = make_simulator(probability=1.0, seed=seed)
    for _ in range(messages):
        data = simulator.next_payload()["data"]
        yield list(zip(data["tethers"], data["craft"], strict=False)), data


def test_tethers_and_crafts_are_paired_slots():
    for seed in range(5):
        for slots, data in run_slots(seed, 400):
            assert len(data["tethers"]) == len(data["craft"]), "one craft per tether slot"
            refs = [t["TetherRef"] for t, _ in slots if t["TetherRef"] != DUMMY]
            assert len(refs) == len(set(refs)), "real tether refs are unique"
            for tether, craft in slots:
                if tether["TetherRef"] == DUMMY:
                    assert tether == {"TetherRef": DUMMY, "aux": 0, "TetherType": 0}
                    assert craft == DUMMY_CRAFT, "an empty slot has a placeholder craft"
                elif craft != DUMMY_CRAFT:
                    assert craft["Tether"] == tether["TetherRef"], "a linked craft carries its tether's ref"


def test_real_craft_ids_are_unique():
    for slots, _ in run_slots(seed=2, messages=500):
        real = [(c["HullId"], c["ModuleId"]) for _, c in slots if c != DUMMY_CRAFT]
        assert len(real) == len(set(real))


def test_slots_go_through_every_state():
    states, lengths, moved, positions = set(), set(), False, {}
    for slots, _ in run_slots(seed=3, messages=1500):
        lengths.add(len(slots))
        for index, (tether, craft) in enumerate(slots):
            ref = tether["TetherRef"]
            if ref == DUMMY:
                states.add("empty")
                continue
            states.add("assigned" if craft == DUMMY_CRAFT else "linked")
            moved |= positions.get(ref, index) != index
            positions[ref] = index
    assert states == {"empty", "assigned", "linked"}
    assert len(lengths) > 1, "slots are added and removed"
    assert moved, "a tether (with its craft) changes position"


def test_repeated_summer_time_hour_is_unambiguous():
    # Israel summer time ends on 2026-10-25 at 02:00 local: 01:30 happens twice.
    first = datetime(2026, 10, 24, 22, 30, tzinfo=timezone.utc)
    second = first + timedelta(hours=1)
    stamps = [
        HabitatSimulator("habitat_05", random.Random(7), 0.0, lambda m=m: m).next_payload()["timestamp"]
        for m in (first, second)
    ]
    assert stamps == ["2026-10-25T01:30:00.000000+03:00", "2026-10-25T01:30:00.000000+02:00"]
    assert [datetime.fromisoformat(s) for s in stamps] == [first, second]