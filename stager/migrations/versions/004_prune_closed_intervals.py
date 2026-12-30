"""The procedure that deletes old closed intervals."""
from alembic import op

revision = "004"
down_revision = "003"


def upgrade() -> None:
    op.execute("""
-- Retention for the event tables. Hypertables use TimescaleDB retention policies; event tables
-- are plain tables, so a scheduled TimescaleDB job deletes closed intervals instead.
-- Open intervals (ended_ts IS NULL) are never deleted: they are the current state.
-- The job itself is registered by `python -m stager migrate` only when RETENTION_DAYS is set.

CREATE OR REPLACE PROCEDURE prune_closed_intervals(job_id INT, config JSONB)
LANGUAGE plpgsql
AS $$
DECLARE
    cutoff TIMESTAMPTZ := NOW() - (config ->> 'retention')::INTERVAL;
BEGIN
    DELETE FROM campaign_events        WHERE ended_ts < cutoff;
    DELETE FROM interest_center_events WHERE ended_ts < cutoff;
    DELETE FROM available_band_events  WHERE ended_ts < cutoff;
    DELETE FROM landmark_events        WHERE ended_ts < cutoff;
END;
$$;
""")


def downgrade() -> None:
    op.execute("""
SELECT delete_job(job_id) FROM timescaledb_information.jobs WHERE proc_name = 'prune_closed_intervals';
DROP PROCEDURE prune_closed_intervals(INT, JSONB);
""")
