"""The migration files, read without a database."""
from pathlib import Path

import pytest
from alembic.script import ScriptDirectory

from stager.persistence.migrator import alembic_config


@pytest.fixture
def migrations() -> list:
    script = ScriptDirectory.from_config(alembic_config("postgresql://unused", "stager"))
    return list(reversed(list(script.walk_revisions())))


def test_migrations_form_one_line_numbered_without_gaps(migrations):
    versions = [f"{n:03}" for n in range(1, len(migrations) + 1)]
    assert [m.revision for m in migrations] == versions
    assert [m.down_revision for m in migrations] == [None, *versions[:-1]]


def test_file_names_start_with_their_version(migrations):
    for migration in migrations:
        assert Path(migration.path).name.startswith(f"{migration.revision}_")


def test_password_with_a_percent_sign_is_accepted():
    url = "postgresql://stager:50%25off@localhost/habitat"
    assert alembic_config(url, "stager").attributes["database_url"] == url
