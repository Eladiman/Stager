"""Environment-specific storage policies: hypertable chunk size and data retention.

The schema is the same everywhere; how long data is kept is not (1 day on a laptop, forever or
months in production). So these are applied from settings on every `migrate` run, idempotently:
running again with other settings replaces the previous policies.
"""
from __future__ import annotations

import json
import logging
from datetime import timedelta

import asyncpg

logger = logging.getLogger(__name__)

HYPERTABLES = ("craft_telemetry", "tether_telemetry", "habitat_telemetry", "root_snapshots")
PRUNE_PROCEDURE = "prune_closed_intervals"
# Retention jobs run hourly, so data outlives RETENTION_DAYS by at most ~1 hour + 1 chunk.
POLICY_SCHEDULE = timedelta(hours=1)


async def apply_storage_policies(
    connection: asyncpg.Connection, chunk_interval: timedelta, retention: timedelta | None
) -> None:
    async with connection.transaction():
        for table in HYPERTABLES:
            # Affects chunks created from now on; existing chunks keep their size.
            await connection.execute(
                "SELECT set_chunk_time_interval($1::regclass, $2::interval)", table, chunk_interval
            )
            await connection.execute(
                "SELECT remove_retention_policy($1::regclass, if_exists => TRUE)", table
            )
            if retention is not None:
                await connection.execute(
                    "SELECT add_retention_policy($1::regclass, $2::interval,"
                    " schedule_interval => $3::interval)",
                    table,
                    retention,
                    POLICY_SCHEDULE,
                )

        await connection.execute(
            "SELECT delete_job(job_id) FROM timescaledb_information.jobs"
            " WHERE proc_schema = current_schema() AND proc_name = $1",  # not another schema's job
            PRUNE_PROCEDURE,
        )
        if retention is not None:
            await connection.execute(
                "SELECT add_job($1::regproc, $2::interval, config => $3::jsonb)",
                PRUNE_PROCEDURE,
                POLICY_SCHEDULE,
                json.dumps({"retention": f"{int(retention.total_seconds())} seconds"}),
            )

    logger.info(
        "storage: chunk interval %s, retention %s",
        chunk_interval,
        "keep forever" if retention is None else retention,
    )
