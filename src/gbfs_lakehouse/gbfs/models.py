"""Data contracts for the GBFS feeds we ingest.

Operators publish GBFS v1.x, v2.x and v3.x, and many deviate from the spec in small ways
(integer station ids, 0/1 instead of booleans, localized names...). These models normalise
all of them into one shape. Records that still fail validation are *quarantined* row by
row instead of failing the whole snapshot.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator


def parse_timestamp(value: Any) -> datetime:
    """GBFS <=2.x uses POSIX seconds, v3 uses RFC 3339 strings."""
    if isinstance(value, bool):
        raise ValueError("boolean is not a timestamp")
    if isinstance(value, int | float):
        return datetime.fromtimestamp(value, tz=UTC)
    if isinstance(value, str):
        if value.isdigit():
            return datetime.fromtimestamp(int(value), tz=UTC)
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    raise ValueError(f"unsupported timestamp: {value!r}")


# Vélib' (Smovengo) publishes ``lastUpdatedOther`` instead of the spec's ``last_updated``.
LAST_UPDATED_KEYS = ("last_updated", "lastUpdatedOther")


def feed_last_updated(payload: dict[str, Any], feed: str) -> datetime:
    """The feed-level timestamp, wherever the operator put it."""
    for key in LAST_UPDATED_KEYS:
        if payload.get(key) is not None:
            return parse_timestamp(payload[key])
    raise ValueError(f"{feed} feed has no timestamp (looked for {', '.join(LAST_UPDATED_KEYS)})")


def pick_localized(value: Any, preferred: tuple[str, ...] = ("fr", "en")) -> Any:
    """v3 localizes strings as [{"text": ..., "language": ...}]; older versions use plain str."""
    if isinstance(value, list) and value and isinstance(value[0], dict):
        by_lang = {item.get("language"): item.get("text") for item in value}
        for lang in preferred:
            if by_lang.get(lang):
                return by_lang[lang]
        return value[0].get("text")
    return value


class _Record(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    @field_validator("station_id", mode="before", check_fields=False)
    @classmethod
    def _id_as_str(cls, v: Any) -> Any:
        return str(v) if isinstance(v, int) else v

    @classmethod
    def is_placeholder(cls, raw: Any) -> bool:
        """A row the operator publishes but that is not a real record (skipped, not rejected)."""
        return False


class StationInformation(_Record):
    station_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    lat: float = Field(ge=-90, le=90)
    lon: float = Field(ge=-180, le=180)
    capacity: int | None = Field(default=None, ge=0)

    @classmethod
    def is_placeholder(cls, raw: Any) -> bool:
        # Naolib (Nantes) lists unused station slots with no name and no docks. They are not
        # bad data, so they are skipped instead of quarantined and do not count as rejects.
        if not isinstance(raw, dict):
            return False
        name = pick_localized(raw.get("name"))
        return not (isinstance(name, str) and name.strip()) and not raw.get("capacity")

    @model_validator(mode="before")
    @classmethod
    def _normalise(cls, data: Any) -> Any:
        if isinstance(data, dict) and "name" in data:
            data = {**data, "name": pick_localized(data["name"])}
        return data


class StationStatus(_Record):
    station_id: str = Field(min_length=1)
    num_bikes_available: int = Field(ge=0)
    num_ebikes_available: int | None = Field(default=None, ge=0)
    num_docks_available: int | None = Field(default=None, ge=0)
    is_installed: bool
    is_renting: bool
    is_returning: bool
    last_reported: datetime | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalise(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        out = dict(data)
        # v3 renamed bikes -> vehicles
        if "num_bikes_available" not in out and "num_vehicles_available" in out:
            out["num_bikes_available"] = out["num_vehicles_available"]
        out.setdefault("num_ebikes_available", _count_ebikes(out))
        if out.get("last_reported") is not None:
            out["last_reported"] = parse_timestamp(out["last_reported"])
        return out


def _count_ebikes(station: dict[str, Any]) -> int | None:
    # Vélib' (v1 + extension): "num_bikes_available_types": [{"mechanical": 3}, {"ebike": 1}]
    types = station.get("num_bikes_available_types")
    if isinstance(types, list):
        return sum(int(t.get("ebike", 0)) for t in types if isinstance(t, dict))
    # v2.1+: "vehicle_types_available": [{"vehicle_type_id": "ebike", "count": 1}]
    vta = station.get("vehicle_types_available")
    if isinstance(vta, list):
        return sum(
            int(t.get("count", 0))
            for t in vta
            if isinstance(t, dict) and "ebike" in str(t.get("vehicle_type_id", "")).lower()
        )
    return None


class SystemInformation(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    system_id: str
    name: str
    timezone: str = Field(min_length=1)
    operator: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _normalise(cls, data: Any) -> Any:
        if isinstance(data, dict):
            data = {k: pick_localized(v) for k, v in data.items()}
        return data


class Rejected(BaseModel):
    """A record that failed its contract, kept for debugging in the quarantine zone."""

    feed: str
    station_id: str | None
    error: str
    raw: str


class ParsedFeed[T: BaseModel](BaseModel):
    last_updated: datetime
    records: list[T]
    rejected: list[Rejected]
    skipped: int = 0

    @property
    def reject_rate(self) -> float:
        total = len(self.records) + len(self.rejected)
        return len(self.rejected) / total if total else 0.0


def parse_station_feed[T: _Record](
    payload: dict[str, Any], model: type[T], feed: str
) -> ParsedFeed[T]:
    """Validate every station independently so one bad row never drops a snapshot."""
    last_updated = feed_last_updated(payload, feed)
    records: list[T] = []
    rejected: list[Rejected] = []
    skipped = 0
    for raw in payload.get("data", {}).get("stations", []):
        if model.is_placeholder(raw):
            skipped += 1
            continue
        try:
            records.append(model.model_validate(raw))
        except ValidationError as exc:
            rejected.append(
                Rejected(
                    feed=feed,
                    station_id=str(raw.get("station_id")) if isinstance(raw, dict) else None,
                    error=exc.errors(include_url=False)[0]["msg"],
                    raw=json.dumps(raw, default=str)[:2000],
                )
            )
    return ParsedFeed[T](
        last_updated=last_updated, records=records, rejected=rejected, skipped=skipped
    )
