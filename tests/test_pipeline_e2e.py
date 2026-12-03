"""End-to-end: synthetic history -> Dagster bronze asset -> dbt build -> gold marts.

Runs the real orchestration code (no mocks below the HTTP layer) and checks the business
answer the project exists to produce.
"""

from __future__ import annotations

import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pytest

from gbfs_lakehouse import synthetic
from gbfs_lakehouse.config import DBT_PROJECT_DIR, Settings, SystemConfig

pytestmark = pytest.mark.e2e

MONDAY = datetime(2026, 11, 23, 0, 0, tzinfo=UTC)
N_STATIONS = 40


@pytest.fixture(scope="module", autouse=True)
def dbt_manifest() -> None:
    """dagster-dbt needs a manifest at import time (CI runs `dbt parse` the same way)."""
    subprocess.run(
        [str(Path(sys.executable).parent / "dbt"), "parse", "--profiles-dir", "."],
        cwd=DBT_PROJECT_DIR,
        check=True,
        capture_output=True,
    )


def _defs() -> Any:
    from gbfs_lakehouse import definitions

    return definitions


def _resources(tmp_path: Path) -> dict[str, Any]:
    from dagster_dbt import DbtCliResource

    from gbfs_lakehouse.defs.resources import GbfsSource, Lake

    return {
        "source": GbfsSource(mode="synthetic"),
        "lake": Lake(lake_dir=str(tmp_path / "lake")),
        "dbt": DbtCliResource(project_dir=_defs().dbt_project),
    }


def _query(tmp_path: Path, sql: str) -> list[tuple[Any, ...]]:
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        return con.sql(sql).fetchall()


def test_definitions_load() -> None:
    from dagster import Definitions

    Definitions.validate_loadable(_defs().defs)


def test_pipeline_answers_the_rebalancing_question(tmp_path: Path) -> None:
    from dagster import materialize

    from gbfs_lakehouse.cli import backfill_synthetic

    settings = Settings.from_env()
    rows = backfill_synthetic(settings, days=7, every_minutes=20, start=MONDAY)
    assert rows == 7 * 72 * N_STATIONS

    defs = _defs()
    result = materialize([defs.gbfs_bronze, defs.gbfs_dbt_models], resources=_resources(tmp_path))
    assert result.success

    # Every dbt test ran as a Dagster asset check, and none failed.
    checks = result.get_asset_check_evaluations()
    assert len(checks) >= 25
    assert all(c.passed for c in checks if c.severity.value == "ERROR")

    needs = dict(
        _query(
            tmp_path,
            """
            select split_part(station_name, ' ', 1) || '/' || period, mode(rebalancing_need)
            from gold.mart_rebalancing_hotspots
            where day_type = 'weekday'
            group by 1
            """,
        )
    )
    assert needs["Residential/morning_peak"] == "needs_bikes"
    assert needs["Business/morning_peak"] == "needs_docks"
    assert needs["Leisure/morning_peak"] == "balanced"

    (weekend_flags,) = _query(
        tmp_path,
        "select count(*) from gold.mart_rebalancing_hotspots "
        "where day_type = 'weekend' and rebalancing_need <> 'balanced'",
    )
    assert weekend_flags[0] == 0  # no commuter peaks on weekends

    (versions,) = _query(tmp_path, "select count(*), sum(n_versions) from gold.dim_station")
    assert versions == (N_STATIONS, N_STATIONS)


def test_fact_table_is_incremental_and_idempotent(tmp_path: Path) -> None:
    from dagster import materialize

    from gbfs_lakehouse.cli import backfill_synthetic
    from gbfs_lakehouse.gbfs.client import GbfsClient
    from gbfs_lakehouse.ingest import ingest_systems
    from gbfs_lakehouse.lake.writer import LakeWriter

    settings = Settings.from_env()
    backfill_synthetic(settings, days=1, every_minutes=60, start=MONDAY)
    defs = _defs()
    resources = _resources(tmp_path)
    assert materialize([defs.gbfs_dbt_models], resources=resources).success
    ((before,),) = _query(tmp_path, "select count(*) from gold.fct_station_status")
    assert before == 24 * N_STATIONS

    # One new poll, ingested twice (an unchanged feed polled again): one new snapshot.
    instant = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)
    client = GbfsClient(
        httpx.Client(transport=synthetic.make_transport(lambda: instant)), backoff_seconds=0
    )
    system = SystemConfig(id="synthetic", name="S", discovery_url=synthetic.DISCOVERY_URL)
    for _ in range(2):
        ingest_systems(client, LakeWriter(settings.lake_dir), [system], clock=lambda: instant)

    assert materialize([defs.gbfs_dbt_models], resources=resources).success
    ((after,),) = _query(tmp_path, "select count(*) from gold.fct_station_status")
    assert after == before + N_STATIONS

    assert materialize([defs.gbfs_dbt_models], resources=resources).success  # nothing new
    ((again,),) = _query(tmp_path, "select count(*) from gold.fct_station_status")
    assert again == after


def test_station_change_opens_a_new_scd2_version(tmp_path: Path) -> None:
    from dagster import materialize

    from gbfs_lakehouse.gbfs.client import GbfsClient
    from gbfs_lakehouse.ingest import ingest_systems
    from gbfs_lakehouse.lake.writer import LakeWriter

    settings = Settings.from_env()
    system = SystemConfig(id="synthetic", name="S", discovery_url=synthetic.DISCOVERY_URL)
    defs = _defs()
    resources = _resources(tmp_path)
    stations = synthetic.build_stations()

    def poll(at: datetime, sts: list[synthetic.FakeStation]) -> None:
        transport = synthetic.make_transport(lambda: at, stations=sts)
        client = GbfsClient(httpx.Client(transport=transport), backoff_seconds=0)
        ingest_systems(client, LakeWriter(settings.lake_dir), [system], clock=lambda: at)

    poll(MONDAY, stations)
    assert materialize([defs.gbfs_dbt_models], resources=resources).success

    # Station S000 gets 10 more docks, station S001 is removed from the network.
    resized = [stations[0].__class__(**{**stations[0].__dict__, "capacity": 40})]
    poll(datetime(2026, 11, 23, 1, 0, tzinfo=UTC), resized + stations[2:])
    assert materialize([defs.gbfs_dbt_models], resources=resources).success

    rows = dict(
        _query(
            tmp_path,
            "select station_id, (n_versions, capacity, is_active) from gold.dim_station "
            "where station_id in ('1000', '1001')",
        )
    )
    assert rows["1000"] == (2, 40, True)
    assert rows["1001"][2] is False  # closed, kept for history


def test_freshness_check_and_compaction_assets(tmp_path: Path) -> None:
    from dagster import build_asset_check_context, materialize

    from gbfs_lakehouse.cli import backfill_synthetic
    from gbfs_lakehouse.defs.resources import Lake

    defs = _defs()
    lake = Lake(lake_dir=str(tmp_path / "lake"))

    empty = defs.bronze_station_status_is_fresh(context=build_asset_check_context(), lake=lake)
    assert not empty.passed  # no data yet

    backfill_synthetic(Settings.from_env(), days=1, every_minutes=60, start=MONDAY)
    stale = defs.bronze_station_status_is_fresh(context=build_asset_check_context(), lake=lake)
    assert not stale.passed  # history from last month is stale
    assert stale.metadata["stale_systems"].value == ["synthetic"]

    compacted = materialize([defs.bronze_compaction], resources=_resources(tmp_path))
    assert compacted.success
    meta = compacted.asset_materializations_for_node("bronze_compaction")[0].metadata
    assert meta["partitions_compacted"].value == 3  # 3 feeds x 1 closed day
    assert meta["files_merged"].value == 3 * 24
