"""Parser tests on the real message from `tests/fixtures` (see the `habitat_message` fixture).

Each test takes a fresh copy of it, changes what it needs directly, and parses it.
"""
import json
from datetime import datetime, timezone

import pytest

from stager.domain import ActiveBand, Campaign, CraftRow, InterestCenter, Landmark, TetherRow
from stager.parsing import InvalidMessage, parse_message

PLACEHOLDER = {"CraftClass": "NARWAL", "HullId": 0, "Tether": -1, "lat": 0, "long": 0, "Roll": 0, "ModuleId": 0}


@pytest.fixture
def msg(habitat_message: dict) -> dict:
    """A fresh, editable copy of the real message."""
    return habitat_message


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
    assert state.active_band == ActiveBand(1, "noam")
    assert state.landmarks == {}  # none of the six is active


def test_event_state_cannot_be_changed(msg):
    state = parse(msg).state
    with pytest.raises(TypeError):
        state.landmarks[9] = Landmark("new")  # type: ignore[index]


def test_raw_json_is_the_message_as_received(msg):
    assert json.loads(parse(msg).raw_json) == msg


# ----------------------------------------------------------------------------- event state rules


@pytest.mark.parametrize("engaged", [1, 2, -1])
def test_only_active_landmarks_are_kept(msg, engaged):
    msg["data"]["landmarks"][1]["engaged"] = engaged
    assert parse(msg).state.landmarks == {1414962377: Landmark("whales")}


@pytest.mark.parametrize("how", ["missing", "null"])
def test_no_active_band_means_none(msg, how):
    if how == "missing":
        del msg["data"]["active_band"]
    else:
        msg["data"]["active_band"] = None
    assert parse(msg).state.active_band is None


def test_active_band_without_a_name(msg):
    msg["data"]["active_band"] = 77
    assert parse(msg).state.active_band == ActiveBand(77, None)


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
    assert (snapshot.state.active_band, snapshot.state.landmarks, snapshot.crafts, snapshot.tethers) == (ActiveBand(1, None), {}, (), ())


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


# ----------------------------------------------------------------------------- integer ranges

INT32_MAX = 2**31 - 1
INT64_MAX = 2**63 - 1


def put(message: dict, path: str, value) -> None:
    """Set a value by a dotted path, e.g. put(msg, "data.tethers.0.TetherRef", 5)."""
    *parents, last = path.split(".")
    target = message
    for part in parents:
        target = target[int(part)] if part.isdigit() else target[part]
    target[int(last) if last.isdigit() else last] = value


INT32_FIELDS = ["data.tethers.0.aux", "data.landmarks.0.engaged", "data.habitat_up", "data.sifters.TIDE"]
INT64_FIELDS = ["counter", "data.available_bands.0.id", "data.active_band", "data.craft.2.HullId",
                "data.campaigns.0.id", "data.interest_center.time"]


@pytest.mark.parametrize("path", INT32_FIELDS)
def test_int32_fields_accept_their_column_maximum(msg, path):
    put(msg, path, INT32_MAX)
    parse(msg)


@pytest.mark.parametrize("path", INT32_FIELDS)
def test_int32_fields_reject_one_more(msg, path):
    put(msg, path, INT32_MAX + 1)
    assert "less than or equal to 2147483647" in rejection(msg)


@pytest.mark.parametrize("path", INT64_FIELDS)
def test_int64_fields_accept_their_column_maximum(msg, path):
    put(msg, path, INT64_MAX)
    parse(msg)


@pytest.mark.parametrize("path", INT64_FIELDS)
def test_int64_fields_reject_one_more(msg, path):
    put(msg, path, INT64_MAX + 1)
    assert "less than or equal to 9223372036854775807" in rejection(msg)


def test_band_ids_may_exceed_int32(msg):
    msg["data"]["available_bands"][0]["id"] = 5_000_000_000
    msg["data"]["active_band"] = 5_000_000_000
    snapshot = parse(msg)
    assert snapshot.state.active_band == ActiveBand(5_000_000_000, "noam")
    assert snapshot.habitat.active_band == 5_000_000_000


def test_tether_ref_rejects_one_more_than_int32(msg):
    msg["data"]["tethers"][0]["TetherRef"] = INT32_MAX + 1
    assert "TetherRef" in rejection(msg)
