"""Fail unless the database at DATABASE_URL already has every migration of this commit.

CI runs it on main against the dev database, so production never gets a migration that dev did not have.
The dev database may be ahead: develop moves on after a release. Run from stager/:

    python ../scripts/check_migrated.py
"""
from __future__ import annotations

import asyncio
import os
import sys

import asyncpg
from alembic.config import Config
from alembic.script import ScriptDirectory


async def applied_version(database_url: str) -> str | None:
    connection = await asyncpg.connect(database_url)
    try:
        if await connection.fetchval("SELECT to_regclass('alembic_version')") is None:
            return None
        return await connection.fetchval("SELECT version_num FROM alembic_version")
    finally:
        await connection.close()


def main() -> int:
    needed = ScriptDirectory.from_config(Config("alembic.ini")).get_current_head()
    applied = asyncio.run(applied_version(os.environ["DATABASE_URL"]))
    print(f"this commit needs version {needed}, the database has {applied or 'none'}")
    return 0 if applied is not None and applied >= needed else 1  # versions are 001, 002, ...: text order works


if __name__ == "__main__":
    sys.exit(main())
