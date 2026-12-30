import pytest

from habitat_generator.config import Settings


@pytest.fixture(autouse=True)
def clear_habitat_env(monkeypatch):
    for name in ("HABITAT_ID", "HABITAT_IDS", "HABITAT_RANGE"):
        monkeypatch.delenv(name, raising=False)


def test_single_habitat(monkeypatch):
    monkeypatch.setenv("HABITAT_ID", "habitat_05")
    assert Settings().resolved_habitat_ids == ("habitat_05",)


def test_habitat_list(monkeypatch):
    monkeypatch.setenv("HABITAT_IDS", "habitat_01, habitat_04")
    assert Settings().resolved_habitat_ids == ("habitat_01", "habitat_04")


def test_habitat_range_supports_more_than_99(monkeypatch):
    monkeypatch.setenv("HABITAT_RANGE", "98-101")
    assert Settings().resolved_habitat_ids == (
        "habitat_98",
        "habitat_99",
        "habitat_100",
        "habitat_101",
    )


@pytest.mark.parametrize(
    "env",
    [
        {},
        {"HABITAT_ID": "habitat_01", "HABITAT_RANGE": "1-3"},
        {"HABITAT_RANGE": "5-2"},
        {"HABITAT_RANGE": "abc"},
        {"HABITAT_IDS": "habitat_01,habitat_01"},
        {"HABITAT_IDS": "station_1"},
    ],
)
def test_invalid_habitat_config_is_rejected(monkeypatch, env):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValueError):
        Settings()


def test_payload_timezone_defaults_to_israel(monkeypatch):
    monkeypatch.setenv("HABITAT_ID", "habitat_05")
    monkeypatch.delenv("PAYLOAD_TIMEZONE", raising=False)
    assert Settings().zone.key == "Asia/Jerusalem"


def test_unknown_payload_timezone_is_rejected(monkeypatch):
    monkeypatch.setenv("HABITAT_ID", "habitat_05")
    monkeypatch.setenv("PAYLOAD_TIMEZONE", "Mars/Olympus")
    with pytest.raises(ValueError, match="PAYLOAD_TIMEZONE"):
        Settings()
