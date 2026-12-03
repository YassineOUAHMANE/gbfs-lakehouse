from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import httpx
import pyarrow.parquet as pq
import pytest

from gbfs_lakehouse.config import SystemConfig
from gbfs_lakehouse.gbfs.client import GbfsClient
from gbfs_lakehouse.gbfs.models import StationStatus
from gbfs_lakehouse.ingest import ingest_systems
from gbfs_lakehouse.lake.compaction import COMPACTED_NAME, compact_bronze, compact_partition
from gbfs_lakehouse.lake.writer import LakeWriter

T0 = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)


def status(station_id: str, bikes: int = 3) -> StationStatus:
    return StationStatus(
        station_id=station_id,
        num_bikes_available=bikes,
        num_docks_available=5,
        is_installed=True,
        is_renting=True,
        is_returning=True,
    )


def test_partition_layout_and_atomic_names(tmp_path: Path) -> None:
    writer = LakeWriter(tmp_path)
    path = writer.write_records("station_status", "velib", [status("1")], T0, T0)
    partition = tmp_path / "bronze/station_status/system=velib/dt=2026-12-01"
    assert path == partition / f"{int(T0.timestamp())}.parquet"
    assert not list(path.parent.glob("*.tmp"))


def test_rewriting_the_same_snapshot_is_idempotent(tmp_path: Path) -> None:
    writer = LakeWriter(tmp_path)
    for _ in range(3):  # feed not updated between polls
        writer.write_records("station_status", "velib", [status("1"), status("2")], T0, T0)
    files = list((tmp_path / "bronze").rglob("*.parquet"))
    assert len(files) == 1
    assert pq.read_table(files[0]).num_rows == 2


def test_empty_batches_write_nothing(tmp_path: Path) -> None:
    writer = LakeWriter(tmp_path)
    assert writer.write_records("station_status", "velib", [], T0, T0) is None
    assert writer.write_rejected("velib", [], T0, T0) is None


def test_compaction_merges_closed_days_only(tmp_path: Path) -> None:
    writer = LakeWriter(tmp_path)
    for i in range(6):
        t = T0 + timedelta(minutes=5 * i)
        writer.write_records("station_status", "velib", [status("1"), status("2")], t, t)
    today = datetime.now(UTC)
    writer.write_records("station_status", "velib", [status("1")], today, today)
    writer.write_records(
        "station_status", "velib", [status("1")], today + timedelta(seconds=1), today
    )

    results = compact_bronze(tmp_path, before=date(2026, 12, 2))
    assert len(results) == 1
    closed = tmp_path / "bronze/station_status/system=velib/dt=2026-12-01"
    assert [p.name for p in closed.glob("*.parquet")] == [COMPACTED_NAME]
    merged = pq.read_table(closed / COMPACTED_NAME, partitioning=None)
    assert merged.num_rows == 12
    assert "dt" not in merged.column_names  # partition keys stay in the path only
    assert not list(closed.glob(".*"))  # no temp files left behind

    open_day = tmp_path / f"bronze/station_status/system=velib/dt={today:%Y-%m-%d}"
    assert len(list(open_day.glob("*.parquet"))) == 2  # today's partition untouched

    assert compact_bronze(tmp_path, before=date(2026, 12, 2)) == []  # idempotent


def test_compaction_recovers_from_a_crash_without_duplicating_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = LakeWriter(tmp_path)
    for i in range(3):
        t = T0 + timedelta(minutes=5 * i)
        writer.write_records("station_status", "velib", [status("1"), status("2")], t, t)
    partition = tmp_path / "bronze/station_status/system=velib/dt=2026-12-01"
    inputs = sorted(partition.glob("*.parquet"))

    # Crash after the merged file is renamed into place but before the inputs are deleted.
    def crash(self: Path) -> None:
        raise OSError("killed")

    monkeypatch.setattr(Path, "unlink", crash)
    with pytest.raises(OSError, match="killed"):
        compact_partition(partition)
    monkeypatch.undo()
    assert len(list(partition.glob("*.parquet"))) == 4  # merged file + 3 leftovers

    # A late file for the same day arrives before the next run.
    late = T0 + timedelta(hours=1)
    writer.write_records("station_status", "velib", [status("1")], late, late)

    result = compact_partition(partition)
    assert result is not None
    assert [p.name for p in partition.glob("*.parquet")] == [COMPACTED_NAME]
    merged = pq.read_table(partition / COMPACTED_NAME, partitioning=None)
    assert merged.num_rows == 3 * 2 + 1  # every row exactly once
    assert not any(p.exists() for p in inputs)


def test_one_failing_operator_does_not_block_the_others(
    tmp_path: Path, velib_transport: Callable[..., httpx.MockTransport]
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "down.test":
            return httpx.Response(503)
        response: httpx.Response = velib_transport().handle_request(request)
        return response

    client = GbfsClient(httpx.Client(transport=httpx.MockTransport(handler)), backoff_seconds=0)
    systems = [
        SystemConfig(id="velib", name="Vélib'", discovery_url="https://velib.test/gbfs.json"),
        SystemConfig(id="down", name="Down", discovery_url="https://down.test/gbfs.json"),
    ]
    report = ingest_systems(client, LakeWriter(tmp_path), systems, clock=lambda: T0)

    assert [s.system_id for s in report.failed] == ["down"]
    assert report.status_rows == 3
    assert report.reject_rate > 0  # the broken fixture rows were quarantined
    assert list((tmp_path / "bronze/station_status/system=velib").rglob("*.parquet"))
    assert list((tmp_path / "quarantine/station_status/system=velib").rglob("*.parquet"))
    assert not (tmp_path / "bronze/station_status/system=down").exists()
