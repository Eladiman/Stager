"""Where each interval entity is stored: its table, key column and value columns.

The diff names *what* changed (`Entity.LANDMARK`, key 7); this registry says where that lives and builds
the SQL for it. Table and column names are fixed constants here, so building SQL text from them is
safe; values always travel as query parameters ($1, $2, ...).
"""
from __future__ import annotations

from collections.abc import Callable, Hashable, Mapping
from dataclasses import astuple, dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Any

from stager.domain import ActiveBand, Campaign, Entity, InterestCenter, Landmark
from stager.domain.diff import ONLY


@dataclass(frozen=True)
class EntitySpec:
    table: str
    key_column: str | None  # None: one interval per habitat (campaign, interest center, active band)
    value_columns: tuple[str, ...]
    to_columns: Callable[[Any], tuple]  # domain value -> column values, in value_columns order
    from_columns: Callable[..., Any]    # column values -> domain value

    # ------------------------------------------------------------------ SQL

    @property
    def open_sql(self) -> str:
        columns = ("habitat_id", *self._key_columns, *self.value_columns, "started_ts")
        placeholders = ", ".join(f"${n}" for n in range(1, len(columns) + 1))
        return f"INSERT INTO {self.table} ({', '.join(columns)}) VALUES ({placeholders})"

    @property
    def close_sql(self) -> str:
        key = f" AND {self.key_column} = $3" if self.key_column else ""
        return f"UPDATE {self.table} SET ended_ts = $2 WHERE habitat_id = $1{key} AND ended_ts IS NULL"

    @property
    def close_all_as_stale_sql(self) -> str:
        return (
            f"UPDATE {self.table} SET ended_ts = $2, is_stale = TRUE "
            "WHERE habitat_id = $1 AND ended_ts IS NULL"
        )

    @property
    def reopen_stale_sql(self) -> str:
        """Undo `close_all_as_stale_sql`: only the rows it closed at that same time."""
        return (
            f"UPDATE {self.table} SET ended_ts = NULL, is_stale = FALSE "
            "WHERE habitat_id = $1 AND is_stale AND ended_ts = $2"
        )

    @property
    def load_sql(self) -> str:
        columns = ", ".join((*self._key_columns, *self.value_columns))
        return f"SELECT {columns} FROM {self.table} WHERE habitat_id = $1 AND ended_ts IS NULL"

    # ------------------------------------------------------------------ query arguments and rows

    def open_args(self, habitat_id: str, key: Hashable, value: Any, at: datetime) -> tuple:
        return (habitat_id, *self._key_values(key), *self.to_columns(value), at)

    def close_args(self, habitat_id: str, key: Hashable, at: datetime) -> tuple:
        return (habitat_id, at, *self._key_values(key))

    def from_row(self, row: Mapping[str, Any]) -> tuple[Hashable, Any]:
        """An open row as (key, domain value), the shape the diff works with."""
        key = row[self.key_column] if self.key_column else ONLY
        return key, self.from_columns(*(row[column] for column in self.value_columns))

    @property
    def _key_columns(self) -> tuple[str, ...]:
        return (self.key_column,) if self.key_column else ()

    def _key_values(self, key: Hashable) -> tuple:
        return (key,) if self.key_column else ()


ENTITIES: Mapping[Entity, EntitySpec] = MappingProxyType({
    Entity.CAMPAIGN: EntitySpec(
        "campaign_events", None, ("campaign_id", "campaign_name", "start_epoch"), astuple, Campaign
    ),
    Entity.INTEREST_CENTER: EntitySpec(
        "interest_center_events", None,
        ("interest_id", "interest_name", "lat", "lon", "alt", "center_time"), astuple, InterestCenter,
    ),
    Entity.ACTIVE_BAND: EntitySpec(
        "active_band_events", None, ("band_id", "band_name"), astuple, ActiveBand
    ),
    Entity.LANDMARK: EntitySpec(
        "landmark_events", "landmark_id", ("landmark_name",), astuple, Landmark
    ),
})
