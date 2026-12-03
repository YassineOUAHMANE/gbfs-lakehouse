"""Command-line entry point for running the pipeline steps without the Dagster UI."""

from __future__ import annotations

import argparse
import logging
from datetime import UTC, date, datetime, timedelta

import httpx

from gbfs_lakehouse import synthetic
from gbfs_lakehouse.config import Settings, SystemConfig, load_systems
from gbfs_lakehouse.gbfs.client import GbfsClient
from gbfs_lakehouse.ingest import IngestReport, ingest_systems
from gbfs_lakehouse.lake.compaction import compact_bronze
from gbfs_lakehouse.lake.writer import LakeWriter


def _print_report(report: IngestReport) -> None:
    for s in report.systems:
        status = "ok " if s.ok else "ERR"
        print(
            f"[{status}] {s.system_id:<20} stations={s.stations:<5} "
            f"rejected={s.rejected:<4} skipped={s.skipped}"
            + (f"  error={s.error}" if s.error else "")
        )


def backfill_synthetic(
    settings: Settings, days: int, every_minutes: int, start: datetime | None = None
) -> int:
    """Replay `days` of synthetic history through the real ingestion path."""
    start = start or datetime.now(UTC) - timedelta(days=days)
    instants = synthetic.timeline(start, days=days, every_minutes=every_minutes)
    current = {"t": instants[0]}
    client = GbfsClient(
        httpx.Client(transport=synthetic.make_transport(lambda: current["t"])), backoff_seconds=0
    )
    system = SystemConfig(
        id="synthetic", name="Synthetic Grenoble", discovery_url=synthetic.DISCOVERY_URL
    )
    writer = LakeWriter(settings.lake_dir)
    rows = 0
    for t in instants:
        current["t"] = t
        rows += ingest_systems(client, writer, [system], clock=lambda: current["t"]).status_rows
    return rows


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(prog="gbfs-lakehouse")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("ingest", help="poll every configured live system once")
    bf = sub.add_parser("backfill-synthetic", help="generate offline history (no network needed)")
    bf.add_argument("--days", type=int, default=7)
    bf.add_argument("--every-minutes", type=int, default=15)
    sub.add_parser("compact", help="merge small bronze files of closed days")
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    if args.cmd == "ingest":
        report = ingest_systems(
            GbfsClient(), LakeWriter(settings.lake_dir), load_systems(settings.systems_file)
        )
        _print_report(report)
        raise SystemExit(1 if len(report.failed) == len(report.systems) else 0)
    if args.cmd == "backfill-synthetic":
        rows = backfill_synthetic(settings, args.days, args.every_minutes)
        print(f"wrote {rows} synthetic status rows to {settings.lake_dir}")
    if args.cmd == "compact":
        results = compact_bronze(settings.lake_dir, before=date.today())
        for r in results:
            print(f"compacted {r.files_in} files ({r.rows} rows) in {r.partition}")
        print(f"{len(results)} partition(s) compacted")


if __name__ == "__main__":
    main()
