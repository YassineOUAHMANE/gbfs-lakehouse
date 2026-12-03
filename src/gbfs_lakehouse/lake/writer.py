"""Bronze zone writer: append-only, Hive-partitioned, idempotent Parquet files.

Layout::

    {lake}/bronze/{feed}/system={system_id}/dt={YYYY-MM-DD}/{feed_last_updated_epoch}.parquet
    {lake}/quarantine/{feed}/system={system_id}/dt={YYYY-MM-DD}/{feed_last_updated_epoch}.parquet

The file name is the feed's own ``last_updated`` timestamp, so polling an unchanged feed
twice overwrites the same file instead of duplicating rows (idempotent ingestion).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import BaseModel

from gbfs_lakehouse.gbfs.models import Rejected

TS = pa.timestamp("us", tz="UTC")

SCHEMAS: dict[str, pa.Schema] = {
    "system_information": pa.schema(
        [
            ("system_id", pa.string()),
            ("name", pa.string()),
            ("timezone", pa.string()),
            ("operator", pa.string()),
            ("feed_last_updated", TS),
            ("ingested_at", TS),
        ]
    ),
    "station_information": pa.schema(
        [
            ("system_id", pa.string()),
            ("station_id", pa.string()),
            ("name", pa.string()),
            ("lat", pa.float64()),
            ("lon", pa.float64()),
            ("capacity", pa.int32()),
            ("feed_last_updated", TS),
            ("ingested_at", TS),
        ]
    ),
    "station_status": pa.schema(
        [
            ("system_id", pa.string()),
            ("station_id", pa.string()),
            ("num_bikes_available", pa.int32()),
            ("num_ebikes_available", pa.int32()),
            ("num_docks_available", pa.int32()),
            ("is_installed", pa.bool_()),
            ("is_renting", pa.bool_()),
            ("is_returning", pa.bool_()),
            ("last_reported", TS),
            ("feed_last_updated", TS),
            ("ingested_at", TS),
        ]
    ),
    "quarantine": pa.schema(
        [
            ("system_id", pa.string()),
            ("feed", pa.string()),
            ("station_id", pa.string()),
            ("error", pa.string()),
            ("raw", pa.string()),
            ("feed_last_updated", TS),
            ("ingested_at", TS),
        ]
    ),
}


class LakeWriter:
    def __init__(self, lake_dir: Path) -> None:
        self.lake_dir = lake_dir

    def partition_dir(self, zone: str, feed: str, system_id: str, when: datetime) -> Path:
        return self.lake_dir / zone / feed / f"system={system_id}" / f"dt={when:%Y-%m-%d}"

    def write_records(
        self,
        feed: str,
        system_id: str,
        records: Sequence[BaseModel],
        feed_last_updated: datetime,
        ingested_at: datetime,
    ) -> Path | None:
        if not records:
            return None
        rows = [
            {
                **r.model_dump(),
                "system_id": system_id,
                "feed_last_updated": feed_last_updated,
                "ingested_at": ingested_at,
            }
            for r in records
        ]
        target = self.partition_dir("bronze", feed, system_id, feed_last_updated)
        return self._write(rows, SCHEMAS[feed], target, f"{int(feed_last_updated.timestamp())}")

    def write_rejected(
        self,
        system_id: str,
        rejected: Sequence[Rejected],
        feed_last_updated: datetime,
        ingested_at: datetime,
    ) -> Path | None:
        if not rejected:
            return None
        feed = rejected[0].feed
        rows = [
            {
                **r.model_dump(),
                "system_id": system_id,
                "feed_last_updated": feed_last_updated,
                "ingested_at": ingested_at,
            }
            for r in rejected
        ]
        target = self.partition_dir("quarantine", feed, system_id, feed_last_updated)
        return self._write(
            rows, SCHEMAS["quarantine"], target, f"{int(feed_last_updated.timestamp())}"
        )

    @staticmethod
    def _write(rows: list[dict[str, Any]], schema: pa.Schema, target: Path, stem: str) -> Path:
        target.mkdir(parents=True, exist_ok=True)
        table = pa.Table.from_pylist(rows, schema=schema)
        final = target / f"{stem}.parquet"
        # Write to a temp file then rename: readers never see a half-written file.
        tmp = target / f".{stem}.{uuid.uuid4().hex[:8]}.tmp"
        pq.write_table(table, tmp, compression="zstd")
        tmp.replace(final)
        return final
