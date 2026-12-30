"""Shared test setup.

Tests under `tests/integration/` are marked `integration` by their folder, and are skipped
unless STAGER_TEST_DATABASE_URL names a TimescaleDB server. Tests under `tests/unit/` need nothing.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

TESTS_DIR = Path(__file__).parent
FIXTURES_DIR = TESTS_DIR / "fixtures"
INTEGRATION_DIR = TESTS_DIR / "integration"
TEST_DATABASE_URL = os.environ.get("STAGER_TEST_DATABASE_URL")


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    skip = pytest.mark.skip(reason="set STAGER_TEST_DATABASE_URL to run integration tests")
    for item in items:
        if INTEGRATION_DIR in item.path.parents:
            item.add_marker(pytest.mark.integration)
            if not TEST_DATABASE_URL:
                item.add_marker(skip)


@pytest.fixture
def habitat_message() -> dict:
    """A real generator message captured from Kafka, freshly loaded so each test may edit it.

    Slot 0 assigned (tether 102, placeholder craft), slot 1 empty, slot 2 linked (tether 242 + craft 279).
    """
    return json.loads((FIXTURES_DIR / "habitat_01_message.json").read_text(encoding="utf-8"))


WHALES = 1414962377  # a landmark id in the fixture message


@pytest.fixture
def entity_samples(habitat_message: dict) -> dict:
    """One real (key, value) per interval entity, taken from the fixture message."""
    from stager.domain import Entity
    from stager.domain.diff import ONLY
    from stager.parsing import parse_message

    next(lm for lm in habitat_message["data"]["landmarks"] if lm["id"] == WHALES)["engaged"] = 1
    state = parse_message("habitat_01", json.dumps(habitat_message)).state
    return {
        Entity.CAMPAIGN: (ONLY, state.campaign),
        Entity.INTEREST_CENTER: (ONLY, state.interest_center),
        Entity.ACTIVE_BAND: (ONLY, state.active_band),
        Entity.LANDMARK: (WHALES, state.landmarks[WHALES]),
    }
