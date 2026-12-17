"""The wire format: habitat messages exactly as producers send them (the outside world).

These models mirror the JSON, producer field names included (`HullId`, `long`, `TetherRef`).
They validate strictly — a counter of "5", 5.0 or true is rejected; ints are accepted for floats —
and ignore unknown fields, so producers can add fields without breaking the stager.
Integers are limited to the range of the database column they are stored in.
Nothing outside `parser.py` should use them: the rest of the stager works with `snapshot.py`.
"""
from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field

# Integers stored in INT / BIGINT columns: a larger value is rejected here, with its field name,
# instead of failing in the database.
Int32 = Annotated[int, Field(ge=-(2**31), le=2**31 - 1)]
Int64 = Annotated[int, Field(ge=-(2**63), le=2**63 - 1)]


class RawModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore", frozen=True, populate_by_name=True)


class RawCampaign(RawModel):
    id: Int64
    name: str
    start_epoch: Int64 = Field(alias="startEpoch")


class RawBand(RawModel):
    id: Int64
    name: str


class RawLandmark(RawModel):
    id: Int64
    name: str
    engaged: Int32


class RawTether(RawModel):
    ref: Int32 = Field(alias="TetherRef")
    aux: Int32
    type: Int32 = Field(alias="TetherType")


class RawCraft(RawModel):
    craft_class: str = Field(alias="CraftClass")
    hull_id: Int64 = Field(alias="HullId")
    module_id: Int64 = Field(alias="ModuleId")
    tether: Int32 | str = Field(alias="Tether")
    lat: float
    lon: float = Field(alias="long")
    roll: float | None = Field(default=None, alias="Roll")


class RawInterestCenter(RawModel):
    id: Int64
    name: str | None = None
    lat: float
    lon: float = Field(alias="long")
    alt: float | None = None
    time: Int64 | None = None


class RawSifters(RawModel):
    tide: Int32 | None = Field(default=None, alias="TIDE")
    plume: Int32 | None = Field(default=None, alias="PLUME")


class RawFilters(RawModel):
    stuff_to_be_send: Int32 | None = None
    more_stuf_to_be_send: Int32 | None = None


class RawData(RawModel):
    # Lists describing current sets are required: an empty list is a real "none".
    available_bands: list[RawBand]
    landmarks: list[RawLandmark]
    tethers: list[RawTether]
    craft: list[RawCraft]
    # Only the current campaign is sent; missing/empty, or a missing/null interest center, means "none".
    campaigns: list[RawCampaign] = []
    interest_center: RawInterestCenter | None = None
    active_band: Int64 | None = None
    habitat_up: Int32 | None = None
    sifters: RawSifters | None = None
    filters: RawFilters | None = None
    suite_path: str | None = None
    suite_version: str | None = None


class RawMessage(RawModel):
    timestamp: str
    counter: Int64
    target_habitat: str = Field(min_length=1)
    data: RawData
    status: str | None = None
    stale_flag: bool | None = None
    captured_at: str | None = None
