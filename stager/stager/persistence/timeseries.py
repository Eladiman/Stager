"""The time-series tables: one row per message (habitat, raw) or per real craft / tether.

Inserts are ON CONFLICT DO NOTHING on (habitat, …, recorded_ts): writing a message twice is harmless.
Columns follow the field order of the row dataclasses in `domain/snapshot.py`.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import astuple, dataclass

from stager.domain import Snapshot


@dataclass(frozen=True)
class Series:
    name: str                                    # the part name used for savepoints and failures
    table: str
    columns: tuple[str, ...]                     # after recorded_ts and habitat_id
    rows: Callable[[Snapshot], Iterable[tuple]]

    @property
    def insert_sql(self) -> str:
        columns = ("recorded_ts", "habitat_id", *self.columns)
        placeholders = ", ".join(f"${n}" for n in range(1, len(columns) + 1))
        return f"INSERT INTO {self.table} ({', '.join(columns)}) VALUES ({placeholders}) ON CONFLICT DO NOTHING"

    def args(self, snapshot: Snapshot) -> list[tuple]:
        return [(snapshot.recorded_ts, snapshot.habitat_id, *row) for row in self.rows(snapshot)]


HABITAT = Series(
    "habitat", "habitat_telemetry",
    ("captured_at", "status", "active_band", "habitat_up", "stale_flag", "sifter_tide", "sifter_plume",
     "stuff_to_be_send", "more_stuf_to_be_send", "suite_path", "suite_version"),
    lambda snapshot: [astuple(snapshot.habitat)],
)
CRAFTS = Series(
    "crafts", "craft_telemetry",
    ("hull_id", "module_id", "craft_class", "tether_label", "lat", "lon", "roll"),
    lambda snapshot: map(astuple, snapshot.crafts),
)
TETHERS = Series(
    "tethers", "tether_telemetry",
    ("tether_ref", "slot_index", "aux", "tether_type"),
    lambda snapshot: map(astuple, snapshot.tethers),
)
RAW = Series("raw", "root_snapshots", ("counter", "raw_payload"), lambda s: [(s.counter, s.raw_json)])

TIME_SERIES = (HABITAT, CRAFTS, TETHERS, RAW)
