"""Settings tests: defaults, environment variables and invalid values."""
from datetime import timedelta

import pytest
from pydantic import ValidationError

from stager.config import Settings


def test_ingestion_defaults(monkeypatch):
    monkeypatch.delenv("ENABLE_RAW_SNAPSHOTS", raising=False)
    monkeypatch.delenv("STALE_AFTER_SECONDS", raising=False)
    settings = Settings()
    assert settings.enable_raw_snapshots is True
    assert settings.stale_after == timedelta(seconds=30)


def test_ingestion_settings_from_environment(monkeypatch):
    monkeypatch.setenv("ENABLE_RAW_SNAPSHOTS", "false")
    monkeypatch.setenv("STALE_AFTER_SECONDS", "45")
    settings = Settings()
    assert settings.enable_raw_snapshots is False
    assert settings.stale_after == timedelta(seconds=45)


def test_reorder_hold(monkeypatch):
    monkeypatch.delenv("REORDER_HOLD_SECONDS", raising=False)
    assert Settings().reorder_hold_seconds == 1.5
    monkeypatch.setenv("REORDER_HOLD_SECONDS", "2.0")
    assert Settings().reorder_hold_seconds == 2.0
    monkeypatch.setenv("REORDER_HOLD_SECONDS", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_in_flight_limit(monkeypatch):
    monkeypatch.delenv("MAX_IN_FLIGHT_PER_PARTITION", raising=False)
    assert Settings().max_in_flight_per_partition == 1000
    monkeypatch.setenv("MAX_IN_FLIGHT_PER_PARTITION", "50")
    assert Settings().max_in_flight_per_partition == 50
    monkeypatch.setenv("MAX_IN_FLIGHT_PER_PARTITION", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_stale_limit_must_be_positive(monkeypatch):
    monkeypatch.setenv("STALE_AFTER_SECONDS", "0")
    with pytest.raises(ValidationError):
        Settings()
