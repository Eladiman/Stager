"""Entry point: `python -m stager <command>`.

Commands:
    migrate     apply pending database migrations and the storage policies from settings
                (chunk size, retention), then exit (compose one-shot / OpenShift Job)
    run         consume habitat telemetry from Kafka into the database until SIGTERM
                (compose service / OpenShift Deployment)
"""
from __future__ import annotations

import argparse
import asyncio

from stager.app import run
from stager.config import Settings
from stager.monitoring import configure_logging
from stager.persistence import apply_storage_policies, connect_with_retry, migrate


async def migrate_and_configure(settings: Settings) -> None:
    await migrate(settings.database_url, settings.database_schema)
    connection = await connect_with_retry(settings.database_url, settings.database_schema)
    try:
        await apply_storage_policies(connection, settings.chunk_interval, settings.retention)
    finally:
        await connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m stager", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", choices=["migrate", "run"])
    args = parser.parse_args()

    settings = Settings()
    if args.command == "migrate":
        configure_logging(settings.log_level)  # no file: a pipeline or Job has no log folder or collector
        asyncio.run(migrate_and_configure(settings))
    elif args.command == "run":
        configure_logging(
            settings.log_level, settings.log_file, max_mb=settings.log_file_max_mb, count=settings.log_file_count
        )
        asyncio.run(run(settings))


if __name__ == "__main__":
    main()
