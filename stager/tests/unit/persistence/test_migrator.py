import pytest

from stager.persistence.migrator import MIGRATIONS_DIR, discover


def write(directory, name, sql="SELECT 1;"):
    (directory / name).write_text(sql, encoding="utf-8")


def test_discovers_files_in_version_order(tmp_path):
    write(tmp_path, "002_second.sql")
    write(tmp_path, "001_first.sql")
    write(tmp_path, "010_tenth.sql")
    assert [m.version for m in discover(tmp_path)] == ["001", "002", "010"]


def test_rejects_badly_named_file(tmp_path):
    write(tmp_path, "1_initial.sql")
    with pytest.raises(ValueError, match="named like"):
        discover(tmp_path)


def test_rejects_duplicate_version(tmp_path):
    write(tmp_path, "001_a.sql")
    write(tmp_path, "001_b.sql")
    with pytest.raises(ValueError, match="Duplicate"):
        discover(tmp_path)


def test_project_migrations_are_numbered_without_gaps():
    versions = [int(m.version) for m in discover(MIGRATIONS_DIR)]
    assert versions == list(range(1, len(versions) + 1))
