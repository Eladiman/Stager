-- band_id and active_band may exceed INT; widen both to BIGINT.
-- A hypertable column type cannot change while chunks are compressed, so decompress first;
-- the compression policy compresses them again on its next run.

ALTER TABLE available_band_events ALTER COLUMN band_id TYPE BIGINT;

SELECT decompress_chunk(chunk, if_compressed => TRUE) FROM show_chunks('habitat_telemetry') AS chunk;
ALTER TABLE habitat_telemetry ALTER COLUMN active_band TYPE BIGINT;
