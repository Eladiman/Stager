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


def test_stale_limit_must_be_positive(monkeypatch):
    monkeypatch.setenv("STALE_AFTER_SECONDS", "0")
    with pytest.raises(ValidationError):
        Settings()
