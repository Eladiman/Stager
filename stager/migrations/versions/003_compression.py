"""Compress hypertable chunks older than 7 days."""
from alembic import op

revision = "003"
down_revision = "002"


def upgrade() -> None:
    op.execute("""
-- Compress hypertable chunks once they are older than 7 days; nothing is ever deleted.
-- segmentby groups rows of the same series, so queries for one habitat/craft/tether
-- decompress only that series; orderby matches the usual newest-first reads.

ALTER TABLE craft_telemetry SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'habitat_id, hull_id, module_id',
    timescaledb.compress_orderby = 'recorded_ts DESC'
);
SELECT add_compression_policy('craft_telemetry', INTERVAL '7 days', if_not_exists => TRUE);

ALTER TABLE tether_telemetry SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'habitat_id, tether_ref',
    timescaledb.compress_orderby = 'recorded_ts DESC'
);
SELECT add_compression_policy('tether_telemetry', INTERVAL '7 days', if_not_exists => TRUE);

ALTER TABLE habitat_telemetry SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'habitat_id',
    timescaledb.compress_orderby = 'recorded_ts DESC'
);
SELECT add_compression_policy('habitat_telemetry', INTERVAL '7 days', if_not_exists => TRUE);

ALTER TABLE root_snapshots SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'habitat_id',
    timescaledb.compress_orderby = 'recorded_ts DESC, counter'
);
SELECT add_compression_policy('root_snapshots', INTERVAL '7 days', if_not_exists => TRUE);
""")


def downgrade() -> None:
    op.execute("""
-- Compression can be switched off only when no chunk is compressed.
SELECT remove_compression_policy('craft_telemetry', if_exists => TRUE);
SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('craft_telemetry') AS chunk;
ALTER TABLE craft_telemetry SET (timescaledb.compress = FALSE);

SELECT remove_compression_policy('tether_telemetry', if_exists => TRUE);
SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('tether_telemetry') AS chunk;
ALTER TABLE tether_telemetry SET (timescaledb.compress = FALSE);

SELECT remove_compression_policy('habitat_telemetry', if_exists => TRUE);
SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('habitat_telemetry') AS chunk;
ALTER TABLE habitat_telemetry SET (timescaledb.compress = FALSE);

SELECT remove_compression_policy('root_snapshots', if_exists => TRUE);
SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('root_snapshots') AS chunk;
ALTER TABLE root_snapshots SET (timescaledb.compress = FALSE);
""")
