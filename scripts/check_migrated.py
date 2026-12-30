"""Fail unless the stager's schema at DATABASE_URL already has every migration of this commit.

CI runs it on main against the dev database, so production never gets a migration that dev did not have.
The dev database may be ahead: develop moves on after a release. Run from stager/:

    python ../scripts/check_migrated.py
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import asyncpg
from alembic.config import Config
from alembic.script import ScriptDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "stager"))
from stager.config import Settings  # noqa: E402


async def applied_version(database_url: str, schema: str) -> str | None:
    connection = await asyncpg.connect(database_url)
    try:
        if await connection.fetchval("SELECT to_regclass($1)", f"{schema}.alembic_version") is None:
            return None
        return await connection.fetchval(f'SELECT version_num FROM "{schema}".alembic_version')
    finally:
        await connection.close()


def main() -> int:
    needed = ScriptDirectory.from_config(Config("alembic.ini")).get_current_head()
    settings = Settings()
    applied = asyncio.run(applied_version(settings.database_url, settings.database_schema))
    print(f"this commit needs version {needed}, schema {settings.database_schema} has {applied or 'none'}")
    return 0 if applied is not None and applied >= needed else 1  # versions are 001, 002, ...: text order works


if __name__ == "__main__":
    sys.exit(main())
