"""Bring the database schema up to date with Alembic (see `migrations/` and `alembic.ini`).

Alembic is used only here. The stager itself reads and writes with asyncpg.
"""
from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import asyncpg
from alembic import command
from alembic.config import Config

from stager.persistence.connection import server_settings

logger = logging.getLogger(__name__)

ALEMBIC_INI = Path(__file__).resolve().parents[2] / "alembic.ini"  # stager/persistence/ → project root


def alembic_config(database_url: str, schema: str) -> Config:
    config = Config(ALEMBIC_INI)
    config.attributes["database_url"] = database_url  # not an ini option: a password may contain "%"
    config.attributes["schema"] = schema
    return config


async def connect_with_retry(
    database_url: str, schema: str, attempts: int = 15, delay_seconds: float = 2.0
) -> asyncpg.Connection:
    for attempt in range(1, attempts + 1):
        try:
            return await asyncpg.connect(database_url, server_settings=server_settings(schema))
        except (OSError, asyncpg.CannotConnectNowError) as error:
            if attempt == attempts:
                raise
            logger.warning("database not reachable (%s), retry %d/%d", error, attempt, attempts)
            await asyncio.sleep(delay_seconds)
    raise AssertionError("unreachable")


async def migrate(database_url: str, schema: str) -> None:
    """Apply every migration the schema does not have yet."""
    connection = await connect_with_retry(database_url, schema)  # wait until the database answers
    await connection.close()
    await asyncio.to_thread(command.upgrade, alembic_config(database_url, schema), "head")  # Alembic is not async
    logger.info("schema %s up to date", schema)
