"""Stager settings. Every field is read from the environment variable of the same name.

Environment variables:
    DATABASE_URL            postgresql://stager:stager@localhost:5432/habitat
    LOG_LEVEL               INFO

    storage (applied by `python -m stager migrate`):
    RETENTION_DAYS          unset = keep data forever (production default).
                            N = delete hypertable data and closed event intervals older than N days.
    CHUNK_INTERVAL_HOURS    168 (7 days). Size of new hypertable chunks; retention drops whole
                            chunks, so keep it well below RETENTION_DAYS (e.g. 1 hour for 1 day).

    ingestion:
    ENABLE_RAW_SNAPSHOTS    true. Also store each message as received in root_snapshots.
    STALE_AFTER_SECONDS     30. A habitat silent for longer is closed as stale: its open intervals
                            end at its last message.
    REORDER_HOLD_SECONDS    1.5. How long a habitat's next message may wait for a missing earlier one.
    MAX_IN_FLIGHT_PER_PARTITION
                            1000. Messages of one partition read but not yet written; reading
                            pauses at this many and resumes at half.
"""
from __future__ import annotations

from datetime import timedelta

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(frozen=True)

    database_url: str = "postgresql://stager:stager@localhost:5432/habitat"
    log_level: str = "INFO"

    retention_days: int | None = Field(default=None, ge=1)
    chunk_interval_hours: int = Field(default=7 * 24, ge=1)

    enable_raw_snapshots: bool = True
    stale_after_seconds: int = Field(default=30, ge=1)
    reorder_hold_seconds: float = Field(default=1.5, gt=0)
    max_in_flight_per_partition: int = Field(default=1000, ge=1)

    @property
    def retention(self) -> timedelta | None:
        return None if self.retention_days is None else timedelta(days=self.retention_days)

    @property
    def chunk_interval(self) -> timedelta:
        return timedelta(hours=self.chunk_interval_hours)

    @property
    def stale_after(self) -> timedelta:
        return timedelta(seconds=self.stale_after_seconds)
