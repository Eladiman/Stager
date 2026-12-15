"""Parser tests. The fixture is a real generator message from Kafka with all three slot states:
slot 0 assigned (tether 102, placeholder craft), slot 1 empty, slot 2 linked (tether 242 + craft 279).

Each test takes a fresh copy of it, changes what it needs directly, and parses it.
"""
import copy
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from stager.parser import InvalidMessage, parse_message
from stager.snapshot import Campaign, CraftRow, InterestCenter, Landmark, TetherRow

FIXTURE = json.loads((Path(__file__).parent / "fixtures" / "habitat_01_message.json").read_text())
PLACEHOLDER = {"CraftClass": "NARWAL", "HullId": 0, "Tether": -1, "lat": 0, "long": 0, "Roll": 0, "ModuleId": 0}


@pytest.fixture
def msg() -> dict:
    """A fresh, editable copy of the real message."""
    return copy.deepcopy(FIXTURE)


def parse(payload: dict, key: str | None = "habitat_01"):
    return parse_message(None if key is None else key.encode(), json.dumps(payload).encode())


def rejection(payload: dict, key: str | None = "habitat_01") -> str:
    with pytest.raises(InvalidMessage) as caught:
        parse(payload, key)
    return caught.value.reason


# ----------------------------------------------------------------------------- the real message


def test_identity_and_time(msg):
    snapshot = parse(msg)
    assert snapshot.habitat_id == "habitat_01"
    assert snapshot.counter == 9
    # 16:55:44 Israel winter time (+02:00) is 14:55:44 UTC
    assert snapshot.recorded_ts == datetime(2026, 12, 15, 14, 55, 44, 439773, tzinfo=timezone.utc)


def test_habitat_row(msg):
    row = parse(msg).habitat
    assert row.captured_at == datetime(2026, 12, 15, 14, 55, 50, 764000, tzinfo=timezone.utc)
    assert (row.status, row.active_band, row.habitat_up, row.stale_flag) == ("success", 1, 0, False)
    assert (row.sifter_tide, row.sifter_plume) == (0, 0)
    assert (row.stuff_to_be_send, row.more_stuf_to_be_send) == (0, 0)
    assert (row.suite_path, row.suite_version) == ("code\\seafloor_main", "12_12_0.txt")


def test_only_real_crafts_and_tethers_become_rows(msg):
    snapshot = parse(msg)
    assert snapshot.tethers == (TetherRow(102, 0, 0, 1), TetherRow(242, 2, 1, 4))
    assert snapshot.crafts == (
        CraftRow(
            hull_id=279,
            module_id=0,
            craft_class="NARWAL",
            tether_label="242",
            lat=15.095210504082186,
            lon=-17.808615502252064,
            roll=1.564632460917312,
        ),
    )


def test_event_state(msg):
    state = parse(msg).state
    assert state.campaign == Campaign(1196, "mission_kelp_mapping", 1797346502248)
    assert state.interest_center == InterestCenter(
        425061916, "Unknown (153.0986105,-26.4820928)", -26.4820928, 153.0986105, 0, 1797346502248
    )
    assert state.bands == {1: "noam", 2: "elad", 3: "michel"}
    assert state.landmarks[1414962377] == Landmark("whales", 0)
    assert len(state.landmarks) == 6


def test_event_state_cannot_be_changed(msg):
    state = parse(msg).state
    with pytest.raises(TypeError):
        state.bands[9] = "new"  # type: ignore[index]


def test_raw_json_is_the_message_as_received(msg):
    assert json.loads(parse(msg).raw_json) == msg


# ----------------------------------------------------------------------------- event state rules


def test_highest_campaign_id_wins_if_several_are_sent(msg):
    msg["data"]["campaigns"] = [
        {"id": 7, "startEpoch": 1, "name": "b"},
        {"id": 9, "startEpoch": 2, "name": "c"},
        {"id": 3, "startEpoch": 0, "name": "a"},
    ]
    assert parse(msg).state.campaign == Campaign(9, "c", 2)


def test_empty_campaign_list_means_no_campaign(msg):
    msg["data"]["campaigns"] = []
    assert parse(msg).state.campaign is None


def test_missing_campaigns_means_no_campaign(msg):
    del msg["data"]["campaigns"]
    assert parse(msg).state.campaign is None


def test_missing_interest_center_means_none(msg):
    del msg["data"]["interest_center"]
    assert parse(msg).state.interest_center is None


def test_null_interest_center_means_none(msg):
    msg["data"]["interest_center"] = None
    assert parse(msg).state.interest_center is None


def test_empty_lists_are_valid(msg):
    for section in ("available_bands", "landmarks", "tethers", "craft"):
        msg["data"][section] = []
    snapshot = parse(msg)
    assert (snapshot.state.bands, snapshot.state.landmarks, snapshot.crafts, snapshot.tethers) == ({}, {}, (), ())


def test_stub_craft_from_the_spec_sample_is_a_placeholder(msg):
    msg["data"]["craft"][0] = {**PLACEHOLDER, "Tether": "Stub"}
    assert [craft.hull_id for craft in parse(msg).crafts] == [279]


def test_text_tether_label_links_like_a_number(msg):
    msg["data"]["craft"][2]["Tether"] = "242"
    assert parse(msg).crafts[0].tether_label == "242"


def test_unknown_fields_are_ignored_but_kept_raw(msg):
    msg["new_field"] = "hello"
    msg["data"]["new_section"] = {"x": 1}
    assert json.loads(parse(msg).raw_json)["new_field"] == "hello"


# ----------------------------------------------------------------------------- rejections


def test_not_utf8():
    with pytest.raises(InvalidMessage, match="not valid UTF-8"):
        parse_message(b"habitat_01", b"\xff\xfe{}")


def test_not_json():
    with pytest.raises(InvalidMessage, match="not valid JSON"):
        parse_message(b"habitat_01", b"{not json")


def test_not_an_object():
    with pytest.raises(InvalidMessage, match="not an object"):
        parse_message(b"habitat_01", b"[1, 2]")


@pytest.mark.parametrize("field", ["counter", "timestamp", "target_habitat", "data"])
def test_missing_required_field(msg, field):
    del msg[field]
    assert field in rejection(msg)


@pytest.mark.parametrize("section", ["available_bands", "landmarks", "tethers", "craft"])
def test_missing_list_section(msg, section):
    del msg["data"][section]
    assert section in rejection(msg)


@pytest.mark.parametrize("counter", ["9", 9.0, True])
def test_counter_must_be_an_integer(msg, counter):
    msg["counter"] = counter
    assert "counter" in rejection(msg)


def test_timestamp_without_offset(msg):
    msg["timestamp"] = "2026-12-15T16:55:44.439773"
    assert "no UTC offset" in rejection(msg)


def test_unreadable_timestamp(msg):
    msg["timestamp"] = "soon"
    assert "timestamp" in rejection(msg)


@pytest.mark.parametrize("key", ["habitat_02", None])
def test_key_must_match_target_habitat(msg, key):
    assert "does not match target_habitat" in rejection(msg, key=key)


def test_lists_of_different_length(msg):
    msg["data"]["craft"].pop()
    assert "differ in length" in rejection(msg)


def test_real_craft_on_an_empty_slot(msg):
    msg["data"]["craft"][1] = {**msg["data"]["craft"][2], "HullId": 5, "Tether": 777}
    assert "slot 1" in rejection(msg)


def test_craft_tether_must_match_its_slot(msg):
    msg["data"]["craft"][2]["Tether"] = 999
    assert "slot 2" in rejection(msg)


def test_duplicate_band_id(msg):
    msg["data"]["available_bands"][1]["id"] = 1
    assert "duplicate band id" in rejection(msg)


def test_duplicate_landmark_id(msg):
    msg["data"]["landmarks"][1]["id"] = msg["data"]["landmarks"][0]["id"]
    assert "duplicate landmark id" in rejection(msg)


def test_duplicate_tether_ref(msg):
    msg["data"]["tethers"][1] = {"TetherRef": 102, "aux": 0, "TetherType": 0}
    assert "duplicate TetherRef" in rejection(msg)


def test_duplicate_real_crafts(msg):
    msg["data"]["craft"][0] = {**msg["data"]["craft"][2], "Tether": 102}  # same hull as slot 2
    assert "duplicate craft" in rejection(msg)


def test_placeholder_crafts_may_repeat(msg):
    assert len(parse(msg).crafts) == 1  # the two placeholders (HullId 0) are not real crafts
