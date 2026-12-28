"""Settings tests: defaults, environment variables, the configuration file and invalid values."""
from datetime import timedelta
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from stager.config import Settings

REPOSITORY_FILE = Path(__file__).resolve().parents[2] / "config" / "config.yaml"


@pytest.fixture(autouse=True)
def no_config_file(monkeypatch):
    monkeypatch.delenv("CONFIG_FILE", raising=False)


@pytest.fixture
def config_file(monkeypatch, tmp_path):
    """Write this text as the configuration file."""
    for name in ("RETENTION_DAYS", "KAFKA_TOPIC"):
        monkeypatch.delenv(name, raising=False)

    def write(text: str) -> None:
        path = tmp_path / "config.yaml"
        path.write_text(text, encoding="utf-8")
        monkeypatch.setenv("CONFIG_FILE", str(path))

    return write


def test_ingestion_defaults(monkeypatch):
    monkeypatch.delenv("ENABLE_RAW_SNAPSHOTS", raising=False)
    monkeypatch.delenv("STALE_AFTER_SECONDS", raising=False)
    settings = Settings()
    assert settings.enable_raw_snapshots is True
    assert settings.stale_after == timedelta(seconds=30)


def test_ingestion_settings_from_environment(monkeypatch):
    monkeypatch.setenv("ENABLE_RAW_SNAPSHOTS", "false")
    monkeypatch.setenv("STALE_AFTER_SECONDS", "45")
    settings = Settings()
    assert settings.enable_raw_snapshots is False
    assert settings.stale_after == timedelta(seconds=45)


def test_reorder_hold(monkeypatch):
    monkeypatch.delenv("REORDER_HOLD_SECONDS", raising=False)
    assert Settings().reorder_hold_seconds == 1.5
    monkeypatch.setenv("REORDER_HOLD_SECONDS", "2.0")
    assert Settings().reorder_hold_seconds == 2.0
    monkeypatch.setenv("REORDER_HOLD_SECONDS", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_in_flight_limit(monkeypatch):
    monkeypatch.delenv("MAX_IN_FLIGHT_PER_PARTITION", raising=False)
    assert Settings().max_in_flight_per_partition == 1000
    monkeypatch.setenv("MAX_IN_FLIGHT_PER_PARTITION", "50")
    assert Settings().max_in_flight_per_partition == 50
    monkeypatch.setenv("MAX_IN_FLIGHT_PER_PARTITION", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_kafka_defaults(monkeypatch):
    for name in ("KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC", "KAFKA_DLQ_TOPIC", "KAFKA_GROUP_ID",
                 "COMMIT_INTERVAL_SECONDS", "DATABASE_POOL_SIZE", "SHUTDOWN_GRACE_SECONDS"):
        monkeypatch.delenv(name, raising=False)
    settings = Settings()
    assert (settings.kafka_topic, settings.kafka_dlq_topic, settings.kafka_group_id) == (
        "habitat.telemetry", "habitat.telemetry.dlq", "stager",
    )
    assert (settings.commit_interval_seconds, settings.database_pool_size, settings.shutdown_grace_seconds) == (
        1.0, 10, 20.0,
    )


@pytest.mark.parametrize(
    "name", ["COMMIT_INTERVAL_SECONDS", "DATABASE_POOL_SIZE", "SHUTDOWN_GRACE_SECONDS", "LIVENESS_TIMEOUT_SECONDS"]
)
def test_runtime_limits_must_be_positive(monkeypatch, name):
    monkeypatch.setenv(name, "0")
    with pytest.raises(ValidationError):
        Settings()


def test_watchdog_interval(monkeypatch):
    monkeypatch.delenv("WATCHDOG_INTERVAL_SECONDS", raising=False)
    assert Settings().watchdog_interval_seconds == 5.0
    monkeypatch.setenv("WATCHDOG_INTERVAL_SECONDS", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_health_settings(monkeypatch):
    for name in ("HEALTH_PORT", "LIVENESS_TIMEOUT_SECONDS"):
        monkeypatch.delenv(name, raising=False)
    assert (Settings().health_port, Settings().liveness_timeout_seconds) == (8081, 120.0)
    monkeypatch.setenv("HEALTH_PORT", "70000")
    with pytest.raises(ValidationError):
        Settings()


def test_stale_limit_must_be_positive(monkeypatch):
    monkeypatch.setenv("STALE_AFTER_SECONDS", "0")
    with pytest.raises(ValidationError):
        Settings()


def test_file_replaces_defaults_and_leaves_the_rest(config_file):
    config_file("retention_days: 3\n")
    settings = Settings()
    assert settings.retention == timedelta(days=3)
    assert settings.kafka_topic == "habitat.telemetry"


def test_environment_wins_over_the_file(config_file, monkeypatch):
    config_file("retention_days: 3\nkafka_topic: from.file\n")
    monkeypatch.setenv("RETENTION_DAYS", "9")
    settings = Settings()
    assert (settings.retention_days, settings.kafka_topic) == (9, "from.file")


@pytest.mark.parametrize("text", ["", "# only a comment\n", "retention_days:\n"])
def test_file_without_values_keeps_the_defaults(config_file, text):
    config_file(text)
    assert Settings().retention is None


@pytest.mark.parametrize("text", ["retention_dayz: 3\n", "retention_days: 0\n", "retention_days: soon\n"])
def test_file_with_an_unknown_name_or_bad_value_is_rejected(config_file, text):
    config_file(text)
    with pytest.raises(ValidationError, match="retention_day"):
        Settings()


def test_missing_file_is_an_error(monkeypatch, tmp_path):
    monkeypatch.setenv("CONFIG_FILE", str(tmp_path / "missing.yaml"))
    with pytest.raises(FileNotFoundError, match="missing.yaml"):
        Settings()


def test_repository_file_is_valid(monkeypatch):
    for name in ("RETENTION_DAYS", "KAFKA_BOOTSTRAP_SERVERS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CONFIG_FILE", str(REPOSITORY_FILE))
    settings = Settings()
    assert (settings.retention_days, settings.kafka_bootstrap_servers) == (1, "kafka:9092")


def test_repository_file_lists_every_setting_except_the_secret():
    names = yaml.safe_load(REPOSITORY_FILE.read_text(encoding="utf-8")).keys()
    assert names == Settings.model_fields.keys() - {"database_url"}


def test_log_file_must_be_able_to_rotate(monkeypatch):
    monkeypatch.setenv("LOG_FILE_COUNT", "1")
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("name", ["", "Stager", "my-schema", 'x"; DROP TABLE t', "1st"])
def test_schema_must_be_a_simple_name(monkeypatch, name):
    monkeypatch.setenv("DATABASE_SCHEMA", name)
    with pytest.raises(ValidationError):
        Settings()
