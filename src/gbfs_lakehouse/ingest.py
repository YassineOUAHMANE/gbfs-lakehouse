"""Orchestrator-agnostic ingestion: poll every system, land bronze + quarantine files.

Failure isolation: one unreachable operator never blocks the others. The caller (Dagster)
decides what to do with the per-system report.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime

from gbfs_lakehouse.config import SystemConfig
from gbfs_lakehouse.gbfs.client import GbfsClient, GbfsError
from gbfs_lakehouse.lake.writer import LakeWriter

log = logging.getLogger(__name__)


@dataclass
class SystemReport:
    system_id: str
    ok: bool
    stations: int = 0
    status_rows: int = 0
    rejected: int = 0
    skipped: int = 0
    feed_last_updated: datetime | None = None
    error: str | None = None


@dataclass
class IngestReport:
    systems: list[SystemReport] = field(default_factory=list)

    @property
    def failed(self) -> list[SystemReport]:
        return [s for s in self.systems if not s.ok]

    @property
    def status_rows(self) -> int:
        return sum(s.status_rows for s in self.systems)

    @property
    def station_rows(self) -> int:
        return sum(s.stations for s in self.systems)

    @property
    def reject_rate(self) -> float:
        total = self.status_rows + self.station_rows
        rejected = sum(s.rejected for s in self.systems)
        return rejected / (total + rejected) if (total + rejected) else 0.0


def ingest_systems(
    client: GbfsClient,
    writer: LakeWriter,
    systems: Iterable[SystemConfig],
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> IngestReport:
    report = IngestReport()
    for cfg in systems:
        ingested_at = clock()
        try:
            snap = client.snapshot(str(cfg.discovery_url))
        except (GbfsError, KeyError, ValueError) as exc:
            log.warning("system %s failed: %s", cfg.id, exc)
            report.systems.append(SystemReport(system_id=cfg.id, ok=False, error=str(exc)))
            continue

        writer.write_records(
            "system_information", cfg.id, [snap.system], snap.status.last_updated, ingested_at
        )
        writer.write_records(
            "station_information",
            cfg.id,
            snap.information.records,
            snap.information.last_updated,
            ingested_at,
        )
        writer.write_records(
            "station_status", cfg.id, snap.status.records, snap.status.last_updated, ingested_at
        )
        for parsed in (snap.information, snap.status):
            writer.write_rejected(cfg.id, parsed.rejected, parsed.last_updated, ingested_at)

        report.systems.append(
            SystemReport(
                system_id=cfg.id,
                ok=True,
                stations=len(snap.information.records),
                status_rows=len(snap.status.records),
                rejected=len(snap.information.rejected) + len(snap.status.rejected),
                skipped=snap.information.skipped + snap.status.skipped,
                feed_last_updated=snap.status.last_updated,
            )
        )
    return report
