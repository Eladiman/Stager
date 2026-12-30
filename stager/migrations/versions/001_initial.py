"""The initial tables."""
from alembic import op

revision = "001"
down_revision = None


def upgrade() -> None:
    op.execute("""
-- Initial schema: CLAUDE.md §3, with one agreed change:
-- tethers are a time series (tether_telemetry hypertable) instead of tether_events,
-- because the tether list is dynamic and a tether's identity is its TetherRef.

CREATE EXTENSION IF NOT EXISTS timescaledb;

-- ============================================================================
-- 1. EVENT-DRIVEN TABLES (interval tracking: started_ts -> ended_ts)
-- ============================================================================

CREATE TABLE campaign_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    campaign_id     BIGINT NOT NULL,
    campaign_name   TEXT NOT NULL,
    start_epoch     BIGINT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_campaign_events_habitat_ts ON campaign_events (habitat_id, started_ts DESC, ended_ts);
CREATE INDEX idx_campaign_events_name_epoch ON campaign_events (campaign_name, start_epoch, started_ts);
CREATE INDEX idx_campaign_events_open ON campaign_events (habitat_id, campaign_id) WHERE ended_ts IS NULL;

CREATE TABLE interest_center_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    interest_id     BIGINT NOT NULL,
    interest_name   TEXT,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    alt             DOUBLE PRECISION,
    center_time     BIGINT,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_interest_center_habitat_ts ON interest_center_events (habitat_id, started_ts DESC, ended_ts);
CREATE INDEX idx_interest_center_open ON interest_center_events (habitat_id, interest_id) WHERE ended_ts IS NULL;

CREATE TABLE available_band_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    band_id         INT NOT NULL,
    band_name       TEXT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_available_bands_habitat_ts ON available_band_events (habitat_id, band_id, started_ts DESC);
CREATE INDEX idx_available_bands_open ON available_band_events (habitat_id, band_id) WHERE ended_ts IS NULL;

CREATE TABLE landmark_events (
    event_id        BIGSERIAL PRIMARY KEY,
    habitat_id      TEXT NOT NULL,
    landmark_id     BIGINT NOT NULL,
    landmark_name   TEXT NOT NULL,
    engaged         INT NOT NULL,
    started_ts      TIMESTAMPTZ NOT NULL,
    ended_ts        TIMESTAMPTZ,
    is_stale        BOOLEAN NOT NULL DEFAULT FALSE,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX idx_landmarks_habitat_ts ON landmark_events (habitat_id, landmark_id, started_ts DESC);
CREATE INDEX idx_landmarks_open ON landmark_events (habitat_id, landmark_id) WHERE ended_ts IS NULL;

-- ============================================================================
-- 2. TIME-SERIES HYPERTABLES (TimescaleDB)
-- ============================================================================

CREATE TABLE craft_telemetry (
    recorded_ts     TIMESTAMPTZ NOT NULL,
    habitat_id      TEXT NOT NULL,
    hull_id         BIGINT NOT NULL,
    module_id       BIGINT NOT NULL,
    craft_class     TEXT NOT NULL,
    tether_label    TEXT,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    roll            DOUBLE PRECISION,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (habitat_id, hull_id, module_id, recorded_ts)
);
SELECT create_hypertable('craft_telemetry', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_craft_telemetry_hull_ts ON craft_telemetry (hull_id, recorded_ts DESC);
CREATE INDEX idx_craft_telemetry_habitat_ts ON craft_telemetry (habitat_id, recorded_ts DESC);

-- One row per real tether (TetherRef <> -1) per message.
-- Joins a craft at the same recorded_ts via craft_telemetry.tether_label = tether_ref::text.
CREATE TABLE tether_telemetry (
    recorded_ts     TIMESTAMPTZ NOT NULL,
    habitat_id      TEXT NOT NULL,
    tether_ref      INT NOT NULL,
    slot_index      INT NOT NULL,
    aux             INT NOT NULL,
    tether_type     INT NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (habitat_id, tether_ref, recorded_ts)
);
SELECT create_hypertable('tether_telemetry', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_tether_telemetry_habitat_ts ON tether_telemetry (habitat_id, recorded_ts DESC);

CREATE TABLE habitat_telemetry (
    recorded_ts          TIMESTAMPTZ NOT NULL,
    captured_at          TIMESTAMPTZ,
    habitat_id           TEXT NOT NULL,
    status               TEXT,
    active_band          INT,
    habitat_up           INT,
    stale_flag           BOOLEAN,
    sifter_tide          INT,
    sifter_plume         INT,
    stuff_to_be_send     INT,
    more_stuf_to_be_send INT,
    suite_path           TEXT,
    suite_version        TEXT,
    ingested_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (habitat_id, recorded_ts)
);
SELECT create_hypertable('habitat_telemetry', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
CREATE INDEX idx_habitat_telemetry_ts ON habitat_telemetry (recorded_ts DESC);

-- ============================================================================
-- 3. STATE COORDINATION & RAW SNAPSHOT BACKUP
-- ============================================================================

CREATE TABLE current_habitat_state (
    habitat_id      TEXT PRIMARY KEY,
    last_counter    BIGINT NOT NULL DEFAULT 0,
    last_seen_ts    TIMESTAMPTZ NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE root_snapshots (
    recorded_ts     TIMESTAMPTZ NOT NULL,
    habitat_id      TEXT NOT NULL,
    counter         BIGINT NOT NULL,
    raw_payload     JSONB NOT NULL,
    archived_to_s3  BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (habitat_id, recorded_ts, counter)
);
SELECT create_hypertable('root_snapshots', 'recorded_ts', chunk_time_interval => INTERVAL '7 days', if_not_exists => TRUE);
""")


def downgrade() -> None:
    raise NotImplementedError("001 creates every table: undoing it would delete all data")
