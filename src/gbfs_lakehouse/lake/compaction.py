"""Small-file compaction for the bronze zone.

Polling every few minutes creates hundreds of small Parquet files per day, which slows
every scan. Once a day is closed, its files are merged into a single file.

Crash safety: the merged file is written to a temp name, renamed into place, and only then
are the inputs deleted. The merged file records the names of the files it contains, so if a
crash happens between the rename and the deletes, the next run deletes those leftovers
instead of merging their rows a second time. The operation is also idempotent: a partition
that already holds a single file is skipped.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

COMPACTED_NAME = "compacted.parquet"
SOURCES_KEY = b"gbfs_lakehouse.compacted_from"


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


def merged_sources(compacted: Path) -> set[str]:
    """Names of the input files already merged into ``compacted``."""
    metadata = pq.read_schema(compacted).metadata or {}
    return set(json.loads(metadata.get(SOURCES_KEY, b"[]")))


def compact_partition(partition: Path) -> CompactionResult | None:
    final = partition / COMPACTED_NAME
    already_merged = merged_sources(final) if final.exists() else set()
    for leftover in partition.glob("*.parquet"):
        # Left behind by a run that crashed after the rename: its rows are already merged.
        if leftover.name in already_merged:
            leftover.unlink()

    files = sorted(partition.glob("*.parquet"))
    if len(files) <= 1:
        return None
    # Read the files as-is: partition values live in the path, never inside the files.
    tables = [pq.read_table(f, partitioning=None).replace_schema_metadata(None) for f in files]
    table = pa.concat_tables(tables)
    # Sort for better compression and min/max pruning on the columns we filter on.
    keys = [c for c in ("station_id", "feed_last_updated") if c in table.column_names]
    table = table.sort_by([(k, "ascending") for k in keys])
    sources = already_merged | {f.name for f in files if f != final}
    table = table.replace_schema_metadata({SOURCES_KEY: json.dumps(sorted(sources)).encode()})
    tmp = partition / f".{COMPACTED_NAME}.tmp"
    pq.write_table(table, tmp, compression="zstd", row_group_size=256_000)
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
