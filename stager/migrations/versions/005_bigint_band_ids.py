"""Widen band_id and active_band to BIGINT."""
from alembic import op

revision = "005"
down_revision = "004"


def upgrade() -> None:
    op.execute("""
-- band_id and active_band may exceed INT; widen both to BIGINT.
-- A hypertable column type cannot change while chunks are compressed, so decompress first;
-- the compression policy compresses them again on its next run.

ALTER TABLE available_band_events ALTER COLUMN band_id TYPE BIGINT;

SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('habitat_telemetry') AS chunk;
ALTER TABLE habitat_telemetry ALTER COLUMN active_band TYPE BIGINT;
""")


def downgrade() -> None:
    op.execute("""
-- Fails, and changes nothing, if a stored id no longer fits in INT.
SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('habitat_telemetry') AS chunk;
ALTER TABLE habitat_telemetry ALTER COLUMN active_band TYPE INT;
ALTER TABLE available_band_events ALTER COLUMN band_id TYPE INT;
""")
