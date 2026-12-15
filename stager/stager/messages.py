"""The wire format: habitat messages exactly as producers send them (the outside world).

These models mirror the JSON, producer field names included (`HullId`, `long`, `TetherRef`).
They validate strictly — a counter of "5", 5.0 or true is rejected; ints are accepted for floats —
and ignore unknown fields, so producers can add fields without breaking the stager.
Nothing outside `parser.py` should use them: the rest of the stager works with `snapshot.py`.
"""
from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field


class RawModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore", frozen=True, populate_by_name=True)


class RawCampaign(RawModel):
    id: int
    name: str
    start_epoch: int = Field(alias="startEpoch")


class RawBand(RawModel):
    id: int
    name: str


class RawLandmark(RawModel):
    id: int
    name: str
    engaged: int


class RawTether(RawModel):
    ref: int = Field(alias="TetherRef")
    aux: int
    type: int = Field(alias="TetherType")


class RawCraft(RawModel):
    craft_class: str = Field(alias="CraftClass")
    hull_id: int = Field(alias="HullId")
    module_id: int = Field(alias="ModuleId")
    tether: int | str = Field(alias="Tether")
    lat: float
    lon: float = Field(alias="long")
    roll: float | None = Field(default=None, alias="Roll")


class RawInterestCenter(RawModel):
    id: int
    name: str | None = None
    lat: float
    lon: float = Field(alias="long")
    alt: float | None = None
    time: int | None = None


class RawSifters(RawModel):
    tide: int | None = Field(default=None, alias="TIDE")
    plume: int | None = Field(default=None, alias="PLUME")


class RawFilters(RawModel):
    stuff_to_be_send: int | None = None
    more_stuf_to_be_send: int | None = None


class RawData(RawModel):
    # Lists describing current sets are required: an empty list is a real "none".
    available_bands: list[RawBand]
    landmarks: list[RawLandmark]
    tethers: list[RawTether]
    craft: list[RawCraft]
    # Only the current campaign is sent; missing/empty, or a missing/null interest center, means "none".
    campaigns: list[RawCampaign] = []
    interest_center: RawInterestCenter | None = None
    active_band: int | None = None
    habitat_up: int | None = None
    sifters: RawSifters | None = None
    filters: RawFilters | None = None
    suite_path: str | None = None
    suite_version: str | None = None


class RawMessage(RawModel):
    timestamp: str
    counter: int
    target_habitat: str = Field(min_length=1)
    data: RawData
    status: str | None = None
    stale_flag: bool | None = None
    captured_at: str | None = None
