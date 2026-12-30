"""Runs the migrations; Alembic executes this file for every command that needs the database.

Each migration has its own transaction, so a failed one leaves no trace and is retried on the next run.
Alembic does not stop two runs from overlapping (two pipelines, several pods), so an advisory lock does:
the second run waits, then finds nothing left to do.

Everything goes into the stager's own schema (DATABASE_SCHEMA), Alembic's version table included.
"""
import logging

from alembic import context
from sqlalchemy import create_engine, make_url, pool, text

from stager.config import Settings
from stager.persistence.connection import search_path

MIGRATION_LOCK_KEY = 0x5354_4147_4552_4D47  # "STAGERMG"

if context.is_offline_mode():
    raise SystemExit("--sql is not supported: the migrations read the database")

logging.basicConfig(level=logging.INFO, format="%(message)s")  # no effect inside `python -m stager`

attributes = context.config.attributes
database_url = attributes.get("database_url") or Settings().database_url
schema = attributes.get("schema") or Settings().database_schema
engine = create_engine(
    make_url(database_url).set(drivername="postgresql+psycopg"), poolclass=pool.NullPool
)
with engine.connect() as connection:
    connection.execute(text("SELECT pg_advisory_lock(:key)"), {"key": MIGRATION_LOCK_KEY})
    # Not CREATE SCHEMA IF NOT EXISTS: it needs the right to create schemas even when there is nothing to do.
    if connection.scalar(text("SELECT to_regnamespace(:schema) IS NULL"), {"schema": schema}):
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    connection.execute(text(f"SET search_path TO {search_path(schema)}"))
    connection.commit()  # the lock and the search path belong to the connection, not to this transaction
    context.configure(
        connection=connection,
        transaction_per_migration=True,
        version_table_schema=schema,  # or Alembic could read another team's public.alembic_version
    )
    with context.begin_transaction():
        context.run_migrations()
