"""Time-series registry tests: columns follow the row dataclasses, and the real message gives its rows."""
import json
from dataclasses import fields

from stager.domain import CraftRow, HabitatRow, TetherRow
from stager.parsing import parse_message
from stager.persistence.timeseries import CRAFTS, HABITAT, RAW, TETHERS, TIME_SERIES


def test_columns_follow_the_row_fields():
    assert HABITAT.columns == tuple(field.name for field in fields(HabitatRow))
    assert CRAFTS.columns == tuple(field.name for field in fields(CraftRow))
    assert TETHERS.columns == tuple(field.name for field in fields(TetherRow))


def test_craft_insert_sql():
    assert CRAFTS.insert_sql == (
        "INSERT INTO craft_telemetry (recorded_ts, habitat_id, hull_id, module_id, craft_class, tether_label, "
        "lat, lon, roll) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING"
    )


def test_rows_from_the_real_message(habitat_message):
    snapshot = parse_message("habitat_01", json.dumps(habitat_message))
    counts = {series.name: len(series.args(snapshot)) for series in TIME_SERIES}
    assert counts == {"habitat": 1, "crafts": 1, "tethers": 2, "raw": 1}

    recorded_ts, habitat_id, counter, raw_payload = RAW.args(snapshot)[0]
    assert (recorded_ts, habitat_id, counter) == (snapshot.recorded_ts, "habitat_01", 9)
    assert json.loads(raw_payload) == habitat_message


def test_every_row_matches_its_columns(habitat_message):
    snapshot = parse_message("habitat_01", json.dumps(habitat_message))
    for series in TIME_SERIES:
        for row in series.args(snapshot):
            assert len(row) == 2 + len(series.columns), series.name
