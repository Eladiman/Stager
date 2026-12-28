"""How a connection finds the stager's tables.

The tables live in a schema of their own (DATABASE_SCHEMA), because the database is shared with other
teams. SQL in this package names tables without the schema; every connection must therefore be opened
with these settings.
"""
from __future__ import annotations


def search_path(schema: str) -> str:
    """Our schema first: tables are created and found there. TimescaleDB's functions are in public."""
    return f'"{schema}", public'


def server_settings(schema: str) -> dict[str, str]:
    """For asyncpg's `server_settings`: applied when a connection opens, and kept until it closes."""
    return {"search_path": search_path(schema)}
