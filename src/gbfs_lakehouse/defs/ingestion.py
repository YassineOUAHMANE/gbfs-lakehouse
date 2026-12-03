"""Bronze assets: one poll of every system lands three feeds at once."""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import duckdb
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    MaterializeResult,
    MetadataValue,
    asset,
    asset_check,
    multi_asset,
)

from gbfs_lakehouse.defs.resources import GbfsSource, Lake
from gbfs_lakehouse.ingest import ingest_systems
from gbfs_lakehouse.lake.compaction import compact_bronze
from gbfs_lakehouse.lake.writer import LakeWriter

MAX_REJECT_RATE = 0.02
MAX_STALENESS = timedelta(minutes=30)

BRONZE = {
    "system_information": AssetKey("bronze_system_information"),
    "station_information": AssetKey("bronze_station_information"),
    "station_status": AssetKey("bronze_station_status"),
}


@multi_asset(
    specs=[
        AssetSpec(
            key,
            group_name="bronze",
            kinds={"parquet"},
            description=f"Raw GBFS `{feed}` snapshots, Hive-partitioned by system and day.",
        )
        for feed, key in BRONZE.items()
    ],
    check_specs=[
        AssetCheckSpec(
            "contract_reject_rate_below_2pct",
            asset=BRONZE["station_status"],
            description="Share of records quarantined by the data contract stays under 2%.",
        ),
        AssetCheckSpec(
            "all_systems_ingested",
            asset=BRONZE["station_status"],
            description="Every configured operator answered this poll.",
        ),
    ],
)
def gbfs_bronze(
    context: AssetExecutionContext, source: GbfsSource, lake: Lake
) -> Iterator[MaterializeResult | AssetCheckResult]:
    client = source.client()
    try:
        report = ingest_systems(client, LakeWriter(lake.path), source.systems())
    finally:
        client.close()

    if not any(s.ok for s in report.systems):
        errors = "; ".join(f"{s.system_id}: {s.error}" for s in report.failed)
        raise RuntimeError(f"no system could be ingested: {errors}")

    per_system = {s.system_id: ("ok" if s.ok else f"FAILED: {s.error}") for s in report.systems}
    yield MaterializeResult(
        asset_key=BRONZE["station_status"],
        metadata={
            "rows": report.status_rows,
            "reject_rate": round(report.reject_rate, 4),
            "systems": MetadataValue.json(per_system),
        },
    )
    yield MaterializeResult(
        asset_key=BRONZE["station_information"],
        metadata={
            "rows": report.station_rows,
            "skipped_placeholders": sum(s.skipped for s in report.systems),
        },
    )
    yield MaterializeResult(
        asset_key=BRONZE["system_information"],
        metadata={"systems_ok": sum(s.ok for s in report.systems)},
    )
    yield AssetCheckResult(
        check_name="contract_reject_rate_below_2pct",
        asset_key=BRONZE["station_status"],
        passed=report.reject_rate <= MAX_REJECT_RATE,
        metadata={"reject_rate": round(report.reject_rate, 4)},
    )
    yield AssetCheckResult(
        check_name="all_systems_ingested",
        asset_key=BRONZE["station_status"],
        passed=not report.failed,
        severity=AssetCheckSeverity.WARN,
        metadata={"failed": MetadataValue.json([s.system_id for s in report.failed])},
    )
    context.log.info("ingested %s status rows from %s systems", report.status_rows, len(per_system))


@asset_check(
    asset=BRONZE["station_status"],
    description="The newest snapshot of every system is less than 30 minutes old.",
)
def bronze_station_status_is_fresh(
    context: AssetCheckExecutionContext, lake: Lake
) -> AssetCheckResult:
    glob = str(lake.path / "bronze" / "station_status" / "*" / "*" / "*.parquet")
    try:
        with duckdb.connect() as con:
            rows = con.execute(
                f"select system_id, max(feed_last_updated) from read_parquet('{glob}') group by 1"
            ).fetchall()
    except duckdb.IOException:
        return AssetCheckResult(passed=False, metadata={"reason": "no bronze files yet"})
    now = datetime.now(UTC)
    lag = {sys_id: (now - ts).total_seconds() / 60 for sys_id, ts in rows}
    stale = sorted(s for s, minutes in lag.items() if minutes > MAX_STALENESS.total_seconds() / 60)
    return AssetCheckResult(
        passed=not stale,
        metadata={
            "lag_minutes": MetadataValue.json({k: round(v, 1) for k, v in lag.items()}),
            "stale_systems": MetadataValue.json(stale),
        },
    )


@asset(
    deps=list(BRONZE.values()),
    group_name="maintenance",
    description="Merges the small files of closed days into one Parquet file per partition.",
)
def bronze_compaction(context: AssetExecutionContext, lake: Lake) -> MaterializeResult:
    results = compact_bronze(lake.path, before=date.today())
    return MaterializeResult(
        metadata={
            "partitions_compacted": len(results),
            "files_merged": sum(r.files_in for r in results),
            "rows": sum(r.rows for r in results),
        }
    )
