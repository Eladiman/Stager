"""Let the cleanup job find the event tables in the stager's own schema."""
from alembic import op

revision = "006"
down_revision = "005"


# Old pods keep running while this is applied: only add things, and remove them in a later release.
def upgrade() -> None:
    op.execute("""
-- TimescaleDB runs the job in a session of its own, which does not have the stager's search path.
-- Without this the job fails every hour, and old closed intervals are never deleted.
ALTER PROCEDURE prune_closed_intervals(INT, JSONB) SET search_path FROM CURRENT;
""")


def downgrade() -> None:
    op.execute("""
ALTER PROCEDURE prune_closed_intervals(INT, JSONB) RESET search_path;
""")
