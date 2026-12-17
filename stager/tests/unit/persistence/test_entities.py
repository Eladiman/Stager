"""Entity registry tests: it covers every entity, round-trips real values and builds consistent SQL."""
import re
from datetime import datetime, timezone

import pytest

from stager.domain import Entity
from stager.domain.diff import ONLY
from stager.persistence.entities import ENTITIES

AT = datetime(2026, 12, 15, 14, 55, 44, tzinfo=timezone.utc)


def placeholders(sql: str) -> int:
    return len(set(re.findall(r"\$\d+", sql)))


def test_every_entity_has_a_table():
    assert set(ENTITIES) == set(Entity)


@pytest.mark.parametrize("entity", list(Entity))
def test_value_round_trips_through_columns(entity, entity_samples):
    spec = ENTITIES[entity]
    key, value = entity_samples[entity]
    columns = spec.to_columns(value)
    assert len(columns) == len(spec.value_columns)
    row = dict(zip(spec.value_columns, columns)) | ({spec.key_column: key} if spec.key_column else {})
    assert spec.from_row(row) == (key, value)


def test_band_sql_and_arguments():
    spec = ENTITIES[Entity.BAND]
    assert spec.open_sql == (
        "INSERT INTO available_band_events (habitat_id, band_id, band_name, started_ts) VALUES ($1, $2, $3, $4)"
    )
    assert spec.close_sql == (
        "UPDATE available_band_events SET ended_ts = $2 WHERE habitat_id = $1 AND band_id = $3 AND ended_ts IS NULL"
    )
    assert spec.load_sql == (
        "SELECT band_id, band_name FROM available_band_events WHERE habitat_id = $1 AND ended_ts IS NULL"
    )
    assert spec.open_args("habitat_01", 2, "elad_v2", AT) == ("habitat_01", 2, "elad_v2", AT)
    assert spec.close_args("habitat_01", 2, AT) == ("habitat_01", AT, 2)


def test_one_per_habitat_entity_has_no_key():
    spec = ENTITIES[Entity.CAMPAIGN]
    assert spec.close_sql == "UPDATE campaign_events SET ended_ts = $2 WHERE habitat_id = $1 AND ended_ts IS NULL"
    assert spec.close_args("habitat_01", ONLY, AT) == ("habitat_01", AT)


@pytest.mark.parametrize("entity", list(Entity))
def test_placeholders_match_arguments(entity, entity_samples):
    spec = ENTITIES[entity]
    key, value = entity_samples[entity]
    assert placeholders(spec.open_sql) == len(spec.open_args("habitat_01", key, value, AT))
    assert placeholders(spec.close_sql) == len(spec.close_args("habitat_01", key, AT))
    assert placeholders(spec.close_all_as_stale_sql) == 2
    assert placeholders(spec.load_sql) == 1
