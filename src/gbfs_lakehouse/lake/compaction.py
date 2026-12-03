"""Small-file compaction for the bronze zone.

Polling every few minutes creates hundreds of small Parquet files per day, which slows
every scan. Once a day is closed, its files are merged into a single file. The operation is
crash-safe (write temp -> rename -> delete inputs) and idempotent (a partition that already
holds one file is skipped).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

COMPACTED_NAME = "compacted.parquet"


@dataclass(frozen=True)
class CompactionResult:
    partition: Path
    files_in: int
    rows: int


def closed_partitions(bronze_dir: Path, before: date) -> list[Path]:
    """Partitions (…/dt=YYYY-MM-DD) strictly older than ``before``."""
    out = []
    for part in sorted(bronze_dir.glob("*/system=*/dt=*")):
        day = date.fromisoformat(part.name.removeprefix("dt="))
        if day < before:
            out.append(part)
    return out


def compact_partition(partition: Path) -> CompactionResult | None:
    files = sorted(p for p in partition.glob("*.parquet"))
    if len(files) <= 1:
        return None
    # Read the files as-is: partition values live in the path, never inside the files.
    table = pa.concat_tables(pq.read_table(f, partitioning=None) for f in files)
    # Sort for better compression and min/max pruning on the columns we filter on.
    keys = [c for c in ("station_id", "feed_last_updated") if c in table.column_names]
    table = table.sort_by([(k, "ascending") for k in keys])
    tmp = partition / f".{COMPACTED_NAME}.tmp"
    pq.write_table(table, tmp, compression="zstd", row_group_size=256_000)
    final = partition / COMPACTED_NAME
    tmp.replace(final)
    for f in files:
        if f != final:
            f.unlink()
    return CompactionResult(partition=partition, files_in=len(files), rows=table.num_rows)


def compact_bronze(lake_dir: Path, before: date) -> list[CompactionResult]:
    results = []
    for part in closed_partitions(lake_dir / "bronze", before):
        res = compact_partition(part)
        if res is not None:
            results.append(res)
    return results
