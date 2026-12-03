# gbfs-lakehouse

[![CI](https://github.com/YassineOUAHMANE/gbfs-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/YassineOUAHMANE/gbfs-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12%20|%203.13-3776AB?logo=python&logoColor=white)
![Dagster](https://img.shields.io/badge/orchestration-Dagster-4F43DD)
![dbt](https://img.shields.io/badge/transform-dbt-FF694B?logo=dbt&logoColor=white)
![DuckDB](https://img.shields.io/badge/warehouse-DuckDB-FFF000?logo=duckdb&logoColor=black)

A batch lakehouse built on **live bike-share data**. Every five minutes it polls the public
[GBFS](https://gbfs.org) feeds of Vélib' (Paris) and Naolib (Nantes), lands them as
partitioned Parquet, and models them with dbt into a star schema. The gold layer answers an
operator's question: **which stations run out of bikes or docks, and when, so that
rebalancing trucks go to the right place at the right time.**

![Weekday fill rate by station type](docs/hourly_profile.png)

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[Vélib' GBFS]
        A2[Naolib GBFS]
        A3[Synthetic GBFS<br/>offline mode]
    end

    subgraph Dagster["Dagster (schedules + asset checks)"]
        I[gbfs_bronze<br/>multi-asset]
        C[bronze_compaction<br/>daily]
    end

    subgraph Lake["Parquet lake (Hive partitions)"]
        B[(bronze/<br/>feed/system=/dt=)]
        Q[(quarantine/<br/>rejected rows)]
    end

    subgraph dbt["dbt on DuckDB"]
        S[silver<br/>staging views + SCD2 snapshot]
        G[gold<br/>dims, incremental fact, marts]
    end

    A1 & A2 & A3 -->|httpx + retries| I
    I -->|pydantic contracts| B
    I -->|contract violations| Q
    C -.->|merge small files| B
    B --> S --> G
```

| Layer | Objects | Notes |
|---|---|---|
| **Bronze** | `system_information`, `station_information`, `station_status` | Append-only Parquet, one file per feed `last_updated`, so re-polling is idempotent |
| **Silver** | `stg_gbfs__*` views, `int_station_information__latest`, `snap_station_information` | Typed and renamed; SCD2 history of station renames, moves and resizes |
| **Gold** | `dim_system`, `dim_station`, `fct_station_status` (incremental), `fct_station_availability_hourly`, `mart_rebalancing_hotspots` | Local-time analytics per system timezone |

## Quickstart (offline, about 2 minutes)

No API key and no network needed: a synthetic GBFS system with realistic commuter patterns is
served through the **same** HTTP client, contracts and writer as the live feeds.

```bash
python -m venv .venv && source .venv/bin/activate
make install
make demo        # 7 days of synthetic history -> dbt build (37 models/tests) -> chart
make ui          # Dagster UI on http://localhost:3000
```

```sql
-- duckdb data/warehouse.duckdb
select station_name, period, pct_time_empty, rebalancing_need, priority_rank
from gold.mart_rebalancing_hotspots
where day_type = 'weekday' and rebalancing_need <> 'balanced'
order by period, priority_rank
limit 5;
```

**Live mode.** `make ingest` polls the operators once. `make up` runs the Dagster webserver and
daemon in Docker with all schedules on. Add any of the ~1,000 public GBFS systems to
[`config/systems.yml`](config/systems.yml).

| Schedule | Job | Cadence |
|---|---|---|
| `ingest_job` | poll operators -> bronze + quarantine | every 5 min |
| `transform_job` | `dbt build` (models, snapshot, tests) | hourly |
| `freshness_job` | bronze freshness check | every 15 min |
| `compaction_job` | merge closed-day small files | daily 02:15 Europe/Paris |

## Engineering decisions

- **Idempotent ingestion.** Bronze files are named after the feed's own `last_updated`, so
  polling an unchanged feed overwrites the same file instead of duplicating rows. Writes go
  to a temp file and are then renamed atomically, so readers never see a partial file.
- **Row-level data contracts.** Pydantic models normalise GBFS v1/v2/v3 quirks (integer ids,
  `0/1` booleans, localized names, RFC 3339 vs POSIX timestamps) and operator-specific ones:
  Vélib' publishes `lastUpdatedOther` instead of `last_updated`, and Naolib lists unused
  station slots with no name and no docks, which are skipped rather than counted as errors.
  Invalid rows go to `quarantine/` with the error message and raw payload, so one bad row
  never drops a snapshot. A Dagster asset check fails the run if more than 2% of rows are
  rejected.
- **Failure isolation.** One operator being down never blocks the others. A warn-level asset
  check reports the failure, and the run only fails if every operator is down.
- **Incremental fact table.** `fct_station_status` processes only newly ingested rows
  (`delete+insert` on the natural key) and de-duplicates re-polls. Tests check that it is
  idempotent and grows by exactly one row per station per new snapshot.
- **SCD2 dimension.** A dbt snapshot (`check` strategy, `hard_deletes: invalidate`) keeps
  every version of a station. A removed station is closed, not deleted, so history still joins.
- **Time zones done right.** Facts store UTC and local time, using the IANA timezone each
  system publishes. "Morning peak" in Paris means 07:00-10:00 Paris time, all year round.
- **Small-files compaction.** Polling every 5 minutes creates about 290 files per feed per
  day. A daily asset merges closed partitions into one sorted, zstd-compressed file. The
  merged file records which inputs it contains, so a run that crashes before deleting them
  is cleaned up by the next run instead of double-counting rows. Re-running is a no-op.

## Data quality

37 dbt nodes run on every build. The dbt tests show up in Dagster as asset checks:
`unique`, `not_null`, `relationships` (warn), `accepted_values`, a custom `between` range test,
a custom grain test (`unique_combination_of_columns`), a capacity sanity check (warn) and
source freshness. Ingestion adds three more checks: contract reject rate, all systems
ingested, and bronze freshness.

## Tests

```bash
make lint typecheck   # ruff + mypy --strict
make test             # 39 tests (98% coverage), incl. 5 end-to-end runs of Dagster + dbt
```

The end-to-end tests materialize the real Dagster assets on synthetic data and check:
- the business answer (residential stations need bikes in the morning peak, business
  stations need docks)
- that the fact table is incremental and idempotent
- that resizing or removing a station opens or closes an SCD2 version
- that the freshness check flags stale data and compaction merges closed days

Dependency versions are pinned in `constraints.txt` (used by `make install`, CI and the Docker
image); `make lock` re-resolves it after a change to `pyproject.toml`.

CI runs this on Python 3.12 and 3.13 and builds the Docker image.

## Project layout

```
├── src/gbfs_lakehouse/
│   ├── gbfs/            # HTTP client (discovery, retries) + pydantic contracts
│   ├── lake/            # bronze writer, compaction
│   ├── defs/            # Dagster assets, checks, resources
│   ├── definitions.py   # jobs + schedules
│   ├── ingest.py        # orchestrator-agnostic ingestion
│   └── synthetic.py     # deterministic fake GBFS system
├── dbt/                 # staging -> snapshot -> marts, custom tests
├── tests/               # unit + end-to-end
├── config/systems.yml   # operators to ingest
└── docker-compose.yml   # webserver + daemon
```

## Roadmap

- Swap the local lake for S3/MinIO and Apache Iceberg tables (the writer takes a path; dbt-duckdb reads `s3://`)
- Evidence.dev or Streamlit dashboard on top of `mart_rebalancing_hotspots`
- Forecast station emptiness 1 hour ahead from the hourly fact table

## License

MIT
