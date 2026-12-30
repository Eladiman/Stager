"""Diff tests. States come from the real Kafka message through the parser, so the rules are checked
on real data: `before` is what is open, `message` is the next message, edited as a producer would."""
import copy
import json

import pytest

from stager.domain import NOTHING_OPEN, ActiveBand, Campaign, Close, Entity, InterestCenter, Landmark, Open
from stager.domain import diff_keyed, diff_state
from stager.domain.diff import ONLY
from stager.parsing import parse_message

WHALES = 1414962377  # a landmark id in the fixture


def landmark(message: dict, landmark_id: int = WHALES) -> dict:
    return next(lm for lm in message["data"]["landmarks"] if lm["id"] == landmark_id)


def state_of(message: dict):
    return parse_message(message["target_habitat"], json.dumps(message)).state


@pytest.fixture
def before(habitat_message):
    """What is open now: the state of the real message."""
    return state_of(habitat_message)


@pytest.fixture
def message(habitat_message):
    """The next message: an editable copy of the same one (unchanged unless a test edits it)."""
    return copy.deepcopy(habitat_message)


# ----------------------------------------------------------------------------- diff_keyed: the one rule


def test_unchanged_keys_need_nothing():
    assert diff_keyed({1: "noam"}, {1: "noam"}) == ([], [])


def test_added_key_opens():
    assert diff_keyed({}, {1: "noam"}) == ([], [1])


def test_removed_key_only_closes():
    assert diff_keyed({1: "noam"}, {}) == ([1], [])


def test_changed_value_closes_and_opens():
    assert diff_keyed({1: "noam"}, {1: "noam_v2"}) == ([1], [1])


def test_keys_come_out_sorted():
    assert diff_keyed({9: "a", 4: "b"}, {7: "c", 2: "d"}) == ([4, 9], [2, 7])


# ----------------------------------------------------------------------------- diff_state: the 4 entities


def test_unchanged_ping_changes_nothing(before, message):
    assert diff_state(before, state_of(message)) == ()


def test_landmark_opens_when_it_becomes_active(before, message):
    landmark(message)["engaged"] = 1
    assert diff_state(before, state_of(message)) == (Open(Entity.LANDMARK, WHALES, Landmark("whales")),)


@pytest.mark.parametrize("how", ["not active any more", "gone from the list"])
def test_active_landmark_only_closes(message, how):
    landmark(message)["engaged"] = 1
    active = state_of(message)
    if how == "not active any more":
        landmark(message)["engaged"] = 0
    else:
        message["data"]["landmarks"].remove(landmark(message))
    assert diff_state(active, state_of(message)) == (Close(Entity.LANDMARK, WHALES),)


def test_active_landmark_renamed_closes_and_opens(message):
    landmark(message)["engaged"] = 1
    active = state_of(message)
    landmark(message)["name"] = "blue whales"
    assert diff_state(active, state_of(message)) == (
        Close(Entity.LANDMARK, WHALES), Open(Entity.LANDMARK, WHALES, Landmark("blue whales")),
    )


def test_inactive_landmarks_and_bands_change_nothing(before, message):
    landmark(message)["name"] = "renamed"
    message["data"]["landmarks"].pop(0)
    message["data"]["landmarks"].append({"id": 5, "name": "new", "engaged": 0})
    message["data"]["available_bands"] = [{"id": 1, "name": "noam"}, {"id": 2, "name": "renamed"}, {"id": 4, "name": "dana"}]
    assert diff_state(before, state_of(message)) == ()


def test_active_band_switched(before, message):
    message["data"]["active_band"] = 2
    assert diff_state(before, state_of(message)) == (
        Close(Entity.ACTIVE_BAND, ONLY), Open(Entity.ACTIVE_BAND, ONLY, ActiveBand(2, "elad")),
    )


def test_active_band_renamed(before, message):
    message["data"]["available_bands"][0]["name"] = "noam_v2"
    assert diff_state(before, state_of(message)) == (
        Close(Entity.ACTIVE_BAND, ONLY), Open(Entity.ACTIVE_BAND, ONLY, ActiveBand(1, "noam_v2")),
    )


def test_no_active_band_only_closes(before, message):
    message["data"]["active_band"] = None
    assert diff_state(before, state_of(message)) == (Close(Entity.ACTIVE_BAND, ONLY),)


def test_new_campaign_closes_and_opens(before, message):
    message["data"]["campaigns"] = [{"id": 1197, "startEpoch": 1797350000000, "name": "mission_reef_survey"}]
    assert diff_state(before, state_of(message)) == (
        Close(Entity.CAMPAIGN, ONLY),
        Open(Entity.CAMPAIGN, ONLY, Campaign(1197, "mission_reef_survey", 1797350000000)),
    )


def test_no_campaign_only_closes(before, message):
    message["data"]["campaigns"] = []
    assert diff_state(before, state_of(message)) == (Close(Entity.CAMPAIGN, ONLY),)


def test_interest_center_moved_closes_and_opens(before, message):
    message["data"]["interest_center"].update(lat=-26.5, long=153.2)
    changes = diff_state(before, state_of(message))
    assert changes[0] == Close(Entity.INTEREST_CENTER, ONLY)
    assert changes[1].value == InterestCenter(
        425061916, "Unknown (153.0986105,-26.4820928)", -26.5, 153.2, 0, 1797346502248
    )
    assert len(changes) == 2


def test_no_interest_center_only_closes(before, message):
    del message["data"]["interest_center"]
    assert diff_state(before, state_of(message)) == (Close(Entity.INTEREST_CENTER, ONLY),)


# ----------------------------------------------------------------------------- whole states and ordering


def test_first_message_opens_everything(before):
    changes = diff_state(NOTHING_OPEN, before)
    assert all(isinstance(change, Open) for change in changes)
    assert [change.entity for change in changes] == [Entity.CAMPAIGN, Entity.INTEREST_CENTER, Entity.ACTIVE_BAND]


def test_everything_gone_only_closes(before):
    changes = diff_state(before, NOTHING_OPEN)
    assert all(isinstance(change, Close) for change in changes)
    assert len(changes) == 3


def test_closes_come_before_opens(before, message):
    message["data"]["campaigns"][0]["id"] = 1197
    message["data"]["available_bands"][0]["name"] = "noam_v2"
    landmark(message)["engaged"] = 1
    kinds = [type(change) for change in diff_state(before, state_of(message))]
    assert kinds == [Close, Close, Open, Open, Open]


def test_same_input_gives_same_output(before, message):
    message["data"]["available_bands"] = []
    new = state_of(message)
    assert diff_state(before, new) == diff_state(before, new)
