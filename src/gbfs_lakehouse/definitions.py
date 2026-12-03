"""Dagster entry point: `dagster dev -m gbfs_lakehouse.definitions`."""

from __future__ import annotations

import os

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)
from dagster_dbt import DbtCliResource

from gbfs_lakehouse.defs.ingestion import (
    BRONZE,
    bronze_compaction,
    bronze_station_status_is_fresh,
    gbfs_bronze,
)
from gbfs_lakehouse.defs.resources import GbfsSource, Lake
from gbfs_lakehouse.defs.transform import dbt_project, gbfs_dbt_models

bronze_selection = AssetSelection.assets(*BRONZE.values())

ingest_job = define_asset_job(
    "ingest_job", selection=bronze_selection, description="Poll every operator once."
)
transform_job = define_asset_job(
    "transform_job",
    selection=AssetSelection.assets(gbfs_dbt_models),
    description="dbt build: silver + gold models, SCD2 snapshot and all data tests.",
)
freshness_job = define_asset_job(
    "freshness_job", selection=AssetSelection.checks(bronze_station_status_is_fresh)
)
compaction_job = define_asset_job(
    "compaction_job", selection=AssetSelection.assets(bronze_compaction)
)

_schedule_status = (
    DefaultScheduleStatus.RUNNING
    if os.environ.get("SCHEDULES_ON", "false").lower() == "true"
    else DefaultScheduleStatus.STOPPED
)

defs = Definitions(
    assets=[gbfs_bronze, gbfs_dbt_models, bronze_compaction],
    asset_checks=[bronze_station_status_is_fresh],
    jobs=[ingest_job, transform_job, freshness_job, compaction_job],
    schedules=[
        ScheduleDefinition(
            job=ingest_job, cron_schedule="*/5 * * * *", default_status=_schedule_status
        ),
        ScheduleDefinition(
            job=transform_job, cron_schedule="7 * * * *", default_status=_schedule_status
        ),
        ScheduleDefinition(
            job=freshness_job, cron_schedule="*/15 * * * *", default_status=_schedule_status
        ),
        ScheduleDefinition(
            job=compaction_job,
            cron_schedule="15 2 * * *",
            execution_timezone="Europe/Paris",
            default_status=_schedule_status,
        ),
    ],
    resources={
        "source": GbfsSource(mode=os.environ.get("GBFS_MODE", "live")),
        "lake": Lake(),
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)
