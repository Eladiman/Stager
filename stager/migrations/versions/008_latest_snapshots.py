"""The last message of each habitat, as received."""
from alembic import op

revision = "008"
down_revision = "007"


# Old pods keep running while this is applied: only add things, and remove them in a later release.
def upgrade() -> None:
    op.execute("""
-- One row per habitat, overwritten by every newer message (never by a late one).
CREATE TABLE latest_snapshots (
    habitat_id      TEXT PRIMARY KEY,
    recorded_ts     TIMESTAMPTZ NOT NULL,
    counter         BIGINT NOT NULL,
    raw_payload     JSONB NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
""")


def downgrade() -> None:
    op.execute("DROP TABLE latest_snapshots;")
