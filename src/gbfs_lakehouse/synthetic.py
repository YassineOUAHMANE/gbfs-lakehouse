"""A deterministic, GBFS-compliant fake bike-share system.

Used for offline demos, backfills and end-to-end tests. It is served through an
``httpx.MockTransport``, so synthetic data goes through exactly the same client, contracts
and writer as live data.

Stations follow realistic commuter patterns: residential stations empty out during the
morning peak and refill in the evening, business districts do the opposite.
"""

from __future__ import annotations

import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import httpx

BASE_URL = "https://synthetic.gbfs.local"
DISCOVERY_URL = f"{BASE_URL}/gbfs.json"
TIMEZONE = "Europe/Paris"
CENTER = (45.1885, 5.7245)  # Grenoble


@dataclass(frozen=True)
class FakeStation:
    station_id: str
    name: str
    lat: float
    lon: float
    capacity: int
    kind: str  # residential | business | leisure


def build_stations(n: int = 40, seed: int = 7) -> list[FakeStation]:
    rng = random.Random(seed)
    kinds = ["residential", "business", "leisure"]
    stations = []
    for i in range(n):
        kind = kinds[i % 3]
        stations.append(
            FakeStation(
                station_id=f"S{i:03d}",
                name=f"{kind.title()} {i:03d}",
                lat=CENTER[0] + rng.uniform(-0.03, 0.03),
                lon=CENTER[1] + rng.uniform(-0.04, 0.04),
                capacity=rng.choice([15, 20, 25, 30]),
                kind=kind,
            )
        )
    return stations


def fill_ratio(kind: str, local: datetime) -> float:
    """Expected share of docks holding a bike, by station kind and local time."""
    h = local.hour + local.minute / 60
    weekend = local.weekday() >= 5

    def bump(center: float, width: float) -> float:
        return math.exp(-((h - center) ** 2) / (2 * width**2))

    if weekend:
        base = {"residential": 0.55, "business": 0.45, "leisure": 0.6 - 0.45 * bump(15, 2.5)}
        return base[kind]
    if kind == "residential":
        return 0.75 - 0.85 * bump(8.5, 1.5) + 0.15 * bump(19, 1.5)
    if kind == "business":
        return 0.25 + 0.85 * bump(9, 1.5) - 0.2 * bump(18.5, 1.2)
    return 0.5 - 0.2 * bump(14, 3)


def station_status(st: FakeStation, at: datetime, seed: int = 7) -> dict[str, Any]:
    local = at.astimezone(ZoneInfo(TIMEZONE))
    rng = random.Random(f"{seed}-{st.station_id}-{int(at.timestamp())}")
    ratio = min(1.0, max(0.0, fill_ratio(st.kind, local) + rng.gauss(0, 0.05)))
    out_of_service = rng.random() < 0.02
    bikes = round(ratio * st.capacity)
    docks = st.capacity - bikes
    ebikes = min(bikes, round(bikes * 0.35))
    return {
        "station_id": int(st.station_id[1:]) + 1000,  # integer id like Vélib' publishes
        "num_bikes_available": bikes,
        "num_bikes_available_types": [{"mechanical": bikes - ebikes}, {"ebike": ebikes}],
        "num_docks_available": docks,
        "is_installed": 0 if out_of_service else 1,
        "is_renting": 0 if out_of_service else 1,
        "is_returning": 1,
        "last_reported": int(at.timestamp()) - rng.randint(0, 120),
    }


def make_transport(
    clock: Callable[[], datetime], stations: list[FakeStation] | None = None
) -> httpx.MockTransport:
    """An httpx transport answering GBFS requests for the simulated instant ``clock()``."""
    sts = stations or build_stations()

    def handler(request: httpx.Request) -> httpx.Response:
        now = clock()
        envelope = {"last_updated": int(now.timestamp()), "ttl": 60, "version": "1.0"}
        path = request.url.path
        if path == "/gbfs.json":
            feeds = [
                {"name": n, "url": f"{BASE_URL}/{n}.json"}
                for n in ("system_information", "station_information", "station_status")
            ]
            return httpx.Response(200, json={**envelope, "data": {"fr": {"feeds": feeds}}})
        if path == "/system_information.json":
            data = {"system_id": "synthetic", "name": "Synthetic Grenoble", "timezone": TIMEZONE}
            return httpx.Response(200, json={**envelope, "data": data})
        if path == "/station_information.json":
            rows = [
                {
                    "station_id": int(s.station_id[1:]) + 1000,
                    "name": s.name,
                    "lat": s.lat,
                    "lon": s.lon,
                    "capacity": s.capacity,
                }
                for s in sts
            ]
            return httpx.Response(200, json={**envelope, "data": {"stations": rows}})
        if path == "/station_status.json":
            rows = [station_status(s, now) for s in sts]
            return httpx.Response(200, json={**envelope, "data": {"stations": rows}})
        return httpx.Response(404)

    return httpx.MockTransport(handler)


def timeline(start: datetime, days: int, every_minutes: int) -> list[datetime]:
    start = start.astimezone(UTC).replace(second=0, microsecond=0)
    steps = days * 24 * 60 // every_minutes
    return [start + timedelta(minutes=every_minutes * i) for i in range(steps)]
