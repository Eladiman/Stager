"""Keep only active bands and landmarks in the event tables.

Stop the stager before applying this: the previous version still writes to what is removed here.
"""
from alembic import op

revision = "007"
down_revision = "006"

# A replaced procedure loses the search path that 006 gave it, so it is part of the definition here.
PRUNE_PROCEDURE = """
CREATE OR REPLACE PROCEDURE prune_closed_intervals(job_id INT, config JSONB)
LANGUAGE plpgsql
SET search_path FROM CURRENT
AS $$
DECLARE
    cutoff TIMESTAMPTZ := NOW() - (config ->> 'retention')::INTERVAL;
BEGIN
    DELETE FROM campaign_events        WHERE ended_ts < cutoff;
    DELETE FROM interest_center_events WHERE ended_ts < cutoff;
    DELETE FROM {band_table} WHERE ended_ts < cutoff;
    DELETE FROM landmark_events        WHERE ended_ts < cutoff;
END;
$$;
"""


def upgrade() -> None:
    op.execute("""
-- The band a habitat is using. One at a time, so at most one open row per habitat.
-- band_name is NULL when the habitat names no band with this id.
CREATE TABLE active_band_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    band_id         BIGINT NOT NULL,
    band_name       TEXT,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_active_band_habitat_ts ON active_band_events (habitat_id, started_ts DESC, ended_ts);
CREATE UNIQUE INDEX uq_active_band_open ON active_band_events (habitat_id) WHERE ended_ts IS NULL;

DROP TABLE available_band_events;

-- From now on a row means the landmark was active, so the column would always say the same.
DELETE FROM landmark_events WHERE engaged = 0;
ALTER TABLE landmark_events DROP COLUMN engaged;
""")
    op.execute(PRUNE_PROCEDURE.format(band_table="active_band_events"))


def downgrade() -> None:
    op.execute("""
-- Restores the tables, not the deleted rows.
CREATE TABLE available_band_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    band_id         BIGINT NOT NULL,
    band_name       TEXT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_available_bands_habitat_ts ON available_band_events (habitat_id, band_id, started_ts DESC);
CREATE UNIQUE INDEX uq_available_bands_open ON available_band_events (habitat_id, band_id) WHERE ended_ts IS NULL;

DROP TABLE active_band_events;

ALTER TABLE landmark_events ADD COLUMN engaged INT NOT NULL DEFAULT 1;
ALTER TABLE landmark_events ALTER COLUMN engaged DROP DEFAULT;
""")
    op.execute(PRUNE_PROCEDURE.format(band_table="available_band_events"))
