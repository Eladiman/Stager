"""Entry point: `python -m stager <command>`.

Commands:
    migrate     apply pending database migrations and the storage policies from settings
                (chunk size, retention), then exit (compose one-shot / OpenShift Job)
"""
from __future__ import annotations

import argparse
import asyncio
import logging

from stager.config import Settings
from stager.migrate import connect_with_retry, migrate
from stager.storage import apply_storage_policies


async def migrate_and_configure(settings: Settings) -> None:
    await migrate(settings.database_url)
    connection = await connect_with_retry(settings.database_url)
    try:
        await apply_storage_policies(connection, settings.chunk_interval, settings.retention)
    finally:
        await connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m stager", description=__doc__)
    parser.add_argument("command", choices=["migrate"])
    args = parser.parse_args()

    settings = Settings()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    if args.command == "migrate":
        asyncio.run(migrate_and_configure(settings))


if __name__ == "__main__":
    main()
