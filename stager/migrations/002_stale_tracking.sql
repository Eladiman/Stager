-- Cache validation, stale tracking, and at most one open interval per key.

-- state_version: bumped on every change to a habitat (message or watchdog). A pod's cached
--                open intervals are valid only while its version matches the database.
-- is_stale:      the habitat is currently closed as stale; a message within 30 s of
--                last_seen_ts retracts the closure, a later one opens fresh intervals.
ALTER TABLE current_habitat_state
    ADD COLUMN state_version BIGINT  NOT NULL DEFAULT 0,
    ADD COLUMN is_stale      BOOLEAN NOT NULL DEFAULT FALSE;

-- Each key may have at most one open row. The database rejects a second one, so a bug fails
-- the transaction loudly instead of silently corrupting interval history.
-- These replace the non-unique "open" indexes from 001.
DROP INDEX idx_campaign_events_open;
CREATE UNIQUE INDEX uq_campaign_events_open
    ON campaign_events (habitat_id) WHERE ended_ts IS NULL;

DROP INDEX idx_interest_center_open;
CREATE UNIQUE INDEX uq_interest_center_open
    ON interest_center_events (habitat_id) WHERE ended_ts IS NULL;

DROP INDEX idx_available_bands_open;
CREATE UNIQUE INDEX uq_available_bands_open
    ON available_band_events (habitat_id, band_id) WHERE ended_ts IS NULL;

DROP INDEX idx_landmarks_open;
CREATE UNIQUE INDEX uq_landmarks_open
    ON landmark_events (habitat_id, landmark_id) WHERE ended_ts IS NULL;
