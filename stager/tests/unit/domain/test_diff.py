"""Diff tests. States come from the real Kafka message through the parser, so the rules are checked
on real data: `before` is what is open, `message` is the next message, edited as a producer would."""
import copy
import json

import pytest

from stager.domain import NOTHING_OPEN, Campaign, Close, Entity, InterestCenter, Landmark, Open
from stager.domain import diff_keyed, diff_state
from stager.domain.diff import ONLY
from stager.parsing import parse_message

WHALES = 1414962377  # a landmark id in the fixture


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


def test_landmark_engaged_closes_and_reopens(before, message):
    whales = next(lm for lm in message["data"]["landmarks"] if lm["id"] == WHALES)
    whales["engaged"] = 1
    assert diff_state(before, state_of(message)) == (
        Close(Entity.LANDMARK, WHALES),
        Open(Entity.LANDMARK, WHALES, Landmark("whales", 1)),
    )


def test_band_renamed_and_band_removed(before, message):
    message["data"]["available_bands"] = [{"id": 1, "name": "noam"}, {"id": 2, "name": "elad_v2"}]
    assert diff_state(before, state_of(message)) == (
        Close(Entity.BAND, 2),
        Close(Entity.BAND, 3),
        Open(Entity.BAND, 2, "elad_v2"),
    )


def test_band_added_only_opens(before, message):
    message["data"]["available_bands"].append({"id": 4, "name": "dana"})
    assert diff_state(before, state_of(message)) == (Open(Entity.BAND, 4, "dana"),)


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
    assert len(changes) == 1 + 1 + 3 + 6  # campaign, interest center, 3 bands, 6 landmarks


def test_everything_gone_only_closes(before):
    changes = diff_state(before, NOTHING_OPEN)
    assert all(isinstance(change, Close) for change in changes)
    assert len(changes) == 11


def test_closes_come_before_opens(before, message):
    message["data"]["campaigns"][0]["id"] = 1197
    message["data"]["available_bands"][0]["name"] = "noam_v2"
    message["data"]["landmarks"][0]["engaged"] = 1
    kinds = [type(change) for change in diff_state(before, state_of(message))]
    assert kinds == [Close, Close, Close, Open, Open, Open]


def test_same_input_gives_same_output(before, message):
    message["data"]["available_bands"] = []
    new = state_of(message)
    assert diff_state(before, new) == diff_state(before, new)
