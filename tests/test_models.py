from __future__ import annotations

from datetime import UTC, datetime

import pytest

from gbfs_lakehouse.gbfs.models import (
    StationInformation,
    StationStatus,
    SystemInformation,
    feed_last_updated,
    parse_station_feed,
    parse_timestamp,
)
from tests.conftest import load_fixture


def test_velib_status_is_normalised() -> None:
    feed = parse_station_feed(
        load_fixture("velib/station_status.json"), StationStatus, "station_status"
    )
    first = feed.records[0]
    assert first.station_id == "213688169"  # int id coerced to str
    assert first.num_ebikes_available == 1  # from num_bikes_available_types
    assert first.is_installed is True  # 0/1 coerced to bool
    assert first.last_reported == datetime.fromtimestamp(1764785980, tz=UTC)
    assert feed.last_updated == datetime.fromtimestamp(1764786060, tz=UTC)


def test_invalid_rows_are_quarantined_not_fatal() -> None:
    feed = parse_station_feed(
        load_fixture("velib/station_status.json"), StationStatus, "station_status"
    )
    assert len(feed.records) == 3
    assert len(feed.rejected) == 1
    rejected = feed.rejected[0]
    assert rejected.station_id == "99999"
    assert "greater than or equal to 0" in rejected.error
    assert feed.reject_rate == pytest.approx(0.25)


def test_station_information_rejects_impossible_coordinates() -> None:
    feed = parse_station_feed(
        load_fixture("velib/station_information.json"), StationInformation, "station_information"
    )
    assert {r.station_id for r in feed.records} == {"213688169", "36255", "37815204"}
    assert feed.rejected[0].station_id == "99999"


def test_gbfs_v2_vehicle_types_count_ebikes() -> None:
    status = StationStatus.model_validate(
        {
            "station_id": "a",
            "num_bikes_available": 5,
            "vehicle_types_available": [
                {"vehicle_type_id": "classic", "count": 3},
                {"vehicle_type_id": "ebike_v2", "count": 2},
            ],
            "num_docks_available": 4,
            "is_installed": True,
            "is_renting": True,
            "is_returning": False,
        }
    )
    assert status.num_ebikes_available == 2
    assert status.is_returning is False


def test_gbfs_v3_shapes() -> None:
    status = StationStatus.model_validate(
        {
            "station_id": "x",
            "num_vehicles_available": 7,
            "is_installed": True,
            "is_renting": True,
            "is_returning": True,
            "last_reported": "2026-12-03T08:15:00Z",
        }
    )
    assert status.num_bikes_available == 7
    assert status.num_ebikes_available is None
    assert status.last_reported == datetime(2026, 12, 3, 8, 15, tzinfo=UTC)

    info = StationInformation.model_validate(
        {
            "station_id": "x",
            "name": [{"text": "Gare", "language": "en"}, {"text": "La Gare", "language": "fr"}],
            "lat": 45.19,
            "lon": 5.71,
        }
    )
    assert info.name == "La Gare"  # French preferred


def test_system_information_requires_timezone() -> None:
    with pytest.raises(ValueError):
        SystemInformation.model_validate({"system_id": "s", "name": "S"})


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (0, datetime(1970, 1, 1, tzinfo=UTC)),
        ("1764786000", datetime.fromtimestamp(1764786000, tz=UTC)),
        ("2026-12-03T10:00:00+01:00", datetime(2026, 12, 3, 9, 0, tzinfo=UTC)),
        ("2026-12-03T09:00:00", datetime(2026, 12, 3, 9, 0, tzinfo=UTC)),
    ],
)
def test_parse_timestamp(raw: object, expected: datetime) -> None:
    assert parse_timestamp(raw) == expected


@pytest.mark.parametrize("raw", [True, None, [1]])
def test_parse_timestamp_rejects_garbage(raw: object) -> None:
    with pytest.raises(ValueError):
        parse_timestamp(raw)


def test_feed_timestamp_falls_back_to_velib_key() -> None:
    assert feed_last_updated({"last_updated": 0}, "f") == datetime(1970, 1, 1, tzinfo=UTC)
    assert feed_last_updated({"lastUpdatedOther": 0}, "f") == datetime(1970, 1, 1, tzinfo=UTC)
    with pytest.raises(ValueError, match="station_status feed has no timestamp"):
        feed_last_updated({"ttl": 60}, "station_status")


def test_placeholder_stations_are_skipped_not_rejected() -> None:
    # Naolib (Nantes) publishes unused slots like this one alongside real stations.
    placeholder = {"station_id": "2", "name": "", "lat": 47.2, "lon": -1.5, "capacity": 0}
    unnamed_but_real = {"station_id": "3", "name": "", "lat": 47.2, "lon": -1.5, "capacity": 12}
    real = {"station_id": "4", "name": "Commerce", "lat": 47.2, "lon": -1.5, "capacity": 20}
    payload = {"last_updated": 0, "data": {"stations": [placeholder, unnamed_but_real, real]}}
    feed = parse_station_feed(payload, StationInformation, "station_information")
    assert feed.skipped == 1
    assert [r.station_id for r in feed.records] == ["4"]
    assert [r.station_id for r in feed.rejected] == ["3"]  # docks but no name: still bad data
