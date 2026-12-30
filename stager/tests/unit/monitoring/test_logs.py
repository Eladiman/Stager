"""Log tests: what a line looks like as JSON, and how much disk the file may use."""
import json
import logging
from datetime import timedelta

import pytest

from stager import __main__ as cli
from stager.monitoring import configure_logging

logger = logging.getLogger("stager.test")


@pytest.fixture(autouse=True)
def restore_logging():
    """configure_logging replaces the root handlers; put pytest's back."""
    root = logging.getLogger()
    handlers, level = root.handlers[:], root.level
    root.handlers = []  # or `force` would close pytest's own handlers
    yield
    for handler in root.handlers:
        handler.close()
    root.handlers, root.level = handlers, level


@pytest.fixture
def file(tmp_path):
    return tmp_path / "stager.log"


def lines(file) -> list[dict]:
    return [json.loads(line) for line in file.read_text(encoding="utf-8").splitlines()]


def test_a_line_is_json_with_its_fields(file):
    configure_logging("INFO", file)
    logger.warning("%s: %d lost", "habitat_03", 2, extra={"habitat_id": "habitat_03", "lost": 2})

    [line] = lines(file)
    assert line.pop("timestamp").endswith("+00:00")
    assert line == {
        "level": "WARNING", "logger": "stager.test", "message": "habitat_03: 2 lost",
        "habitat_id": "habitat_03", "lost": 2,
    }


def test_an_error_with_its_traceback_is_one_line(file):
    configure_logging("INFO", file)
    try:
        raise ValueError("first\nsecond")
    except ValueError:
        logger.exception("failed")

    [line] = lines(file)
    assert line["message"] == "failed"
    assert line["exception"].startswith("Traceback") and "ValueError: first\nsecond" in line["exception"]


def test_a_value_json_does_not_know_becomes_text(file):
    configure_logging("INFO", file)
    logger.info("שלום", extra={"silent_for": timedelta(seconds=45)})
    [line] = lines(file)
    assert (line["message"], line["silent_for"]) == ("שלום", "0:00:45")


def test_level_applies_to_the_file(file):
    configure_logging("WARNING", file)
    logger.info("hidden")
    logger.warning("shown")
    assert [line["message"] for line in lines(file)] == ["shown"]


def test_old_files_are_deleted(file):
    configure_logging("INFO", file, max_mb=1, count=2)
    logging.getLogger().handlers[0].setLevel(logging.CRITICAL)  # keep the output short
    for n in range(35):
        logger.info("%d %s", n, "x" * 100_000)

    assert sorted(path.name for path in file.parent.iterdir()) == ["stager.log", "stager.log.1"]
    assert all(path.stat().st_size <= 1024 * 1024 for path in file.parent.iterdir())
    assert lines(file)[-1]["message"].startswith("34 ")


def test_stdout_stays_readable(file, capsys):
    configure_logging("INFO", file)
    logger.info("hello", extra={"habitat_id": "habitat_01"})
    assert capsys.readouterr().out.endswith("INFO [stager.test] hello\n")


def test_missing_folder_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        configure_logging("INFO", tmp_path / "missing" / "stager.log")


@pytest.mark.parametrize(("command", "writes_file"), [("run", True), ("migrate", False)])
def test_only_run_writes_the_file(monkeypatch, file, command, writes_file):
    async def nothing(_settings):
        logger.info("working")

    monkeypatch.delenv("CONFIG_FILE", raising=False)
    monkeypatch.setenv("LOG_FILE", str(file))
    monkeypatch.setattr("sys.argv", ["stager", command])
    monkeypatch.setattr(cli, "run", nothing)
    monkeypatch.setattr(cli, "migrate_and_configure", nothing)

    cli.main()

    assert file.exists() == writes_file
