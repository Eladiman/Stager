"""Settings tests: defaults, environment variables, the configuration file and invalid values."""
import inspect
from datetime import timedelta
from pathlib import Path

import pytest
import yaml
from dotenv import dotenv_values
from pydantic import BaseModel, ValidationError

from stager.config import Settings

REPOSITORY_FILE = Path(__file__).resolve().parents[2] / "config" / "config.yaml"
LOCAL_ENV_TEMPLATE = Path(__file__).resolve().parents[2] / "local.env.example"


@pytest.fixture(autouse=True)
def no_config_file(monkeypatch):
    monkeypatch.delenv("CONFIG_FILE", raising=False)


@pytest.fixture
def config_file(monkeypatch, tmp_path):
    """Write this text as the configuration file."""
    for name in ("RETENTION_DAYS", "INPUT__KAFKA__TOPICS"):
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


def test_kafka_and_runtime_defaults(monkeypatch):
    for name in ("DATABASE_POOL_SIZE", "SHUTDOWN_GRACE_SECONDS", "KAFKA_USERNAME", "KAFKA_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    settings = Settings()
    source = settings.input.kafka
    assert (source.topics, source.group_id) == (["habitat.telemetry"], "stager")
    assert (source.commit_interval_seconds, source.max_messages_in_parallel_total) == (1.0, 5000)
    assert settings.output.kafka.topics.dead_letter == "habitat.telemetry.dlq"
    assert (settings.kafka.security_protocol, settings.kafka_username) == ("PLAINTEXT", None)
    assert (settings.database_pool_size, settings.shutdown_grace_seconds) == (10, 20.0)


@pytest.mark.parametrize(
    "name", ["INPUT__KAFKA__COMMIT_INTERVAL_SECONDS", "INPUT__KAFKA__MAX_MESSAGES_IN_PARALLEL_TOTAL",
             "DATABASE_POOL_SIZE", "SHUTDOWN_GRACE_SECONDS", "LIVENESS_TIMEOUT_SECONDS"]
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
    assert settings.input.kafka.topics == ["habitat.telemetry"]


def test_environment_wins_over_the_file(config_file, monkeypatch):
    config_file("retention_days: 3\ninput: {kafka: {topics: [from.file], group_id: from-file}}\n")
    monkeypatch.setenv("RETENTION_DAYS", "9")
    monkeypatch.setenv("INPUT__KAFKA__GROUP_ID", "from-environment")
    settings = Settings()
    assert settings.retention_days == 9
    assert (settings.input.kafka.topics, settings.input.kafka.group_id) == (["from.file"], "from-environment")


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
    for name in ("RETENTION_DAYS", "KAFKA__BOOTSTRAP_SERVERS"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("CONFIG_FILE", str(REPOSITORY_FILE))
    settings = Settings()
    assert (settings.retention_days, settings.kafka.bootstrap_servers) == (1, ["kafka:9092"])


SECRETS = {"database_url", "kafka_username", "kafka_password"}


def names_of(model) -> dict:
    """Every setting of a model, sections included: {"kafka": {"bootstrap_servers": None, ...}, ...}."""
    return {
        name: names_of(field.annotation) if inspect.isclass(field.annotation)
        and issubclass(field.annotation, BaseModel) else None
        for name, field in model.model_fields.items()
    }


def names_in(values: dict) -> dict:
    return {name: names_in(value) if isinstance(value, dict) else None for name, value in values.items()}


def test_repository_file_lists_every_setting_except_the_secrets():
    listed = names_in(yaml.safe_load(REPOSITORY_FILE.read_text(encoding="utf-8")))
    assert listed == {name: value for name, value in names_of(Settings).items() if name not in SECRETS}


def test_local_env_template_uses_existing_names(monkeypatch):
    """The environment ignores unknown names, so a wrong one in the template would silently do nothing."""
    values = dotenv_values(LOCAL_ENV_TEMPLATE, interpolate=False)
    for name, value in values.items():
        known = names_of(Settings)
        for part in name.lower().split("__"):
            assert part in known, name
            known = known[part]
        monkeypatch.setenv(name, value)
    settings = Settings()
    assert settings.kafka.bootstrap_servers == ["node-1:9092", "node-2:9092", "node-3:9092"]
    assert settings.input.kafka.group_id == "stager-yourname"
    assert settings.output.kafka.topics.dead_letter == "habitat.telemetry.dlq.test"


def test_secured_cluster_with_several_nodes(config_file, monkeypatch):
    config_file(
        "kafka:\n  bootstrap_servers: [kafka-1:9092, kafka-2:9092]\n"
        "  security_protocol: SASL_PLAINTEXT\n  sasl_mechanism: SCRAM-SHA-256\n"
    )
    monkeypatch.setenv("KAFKA_USERNAME", "stager")
    monkeypatch.setenv("KAFKA_PASSWORD", "test-password")
    settings = Settings()
    assert settings.kafka.bootstrap_servers == ["kafka-1:9092", "kafka-2:9092"]
    assert settings.kafka_password.get_secret_value() == "test-password"
    assert "test-password" not in repr(settings)


@pytest.mark.parametrize("text", [
    "input: {kafka: {topics: [one, two]}}", "input: {kafka: {topics: []}}", "input: {kafka: {topic: one}}",
    "kafka: {bootstrap_servers: []}", "kafka: {security_protocol: SSL}", "kafka: {sasl_mechanism: SCRAM}",
    "output: {kafka: {topics: {dead_leter: x}}}", "kafka_topic: habitat.telemetry",
])
def test_wrong_kafka_section_is_rejected(config_file, text):
    config_file(text)
    with pytest.raises(ValidationError):
        Settings()


def test_log_file_must_be_able_to_rotate(monkeypatch):
    monkeypatch.setenv("LOG_FILE_COUNT", "1")
    with pytest.raises(ValidationError):
        Settings()


@pytest.mark.parametrize("name", ["", "Stager", "my-schema", 'x"; DROP TABLE t', "1st"])
def test_schema_must_be_a_simple_name(monkeypatch, name):
    monkeypatch.setenv("DATABASE_SCHEMA", name)
    with pytest.raises(ValidationError):
        Settings()
