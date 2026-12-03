"""Silver and gold layers: the dbt project, loaded as Dagster assets (tests -> asset checks)."""

from collections.abc import Iterator
from typing import Any

from dagster import AssetExecutionContext
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from gbfs_lakehouse.config import DBT_PROJECT_DIR, Settings

Settings.from_env().export_for_dbt()

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)
# In `dagster dev` the manifest is (re)built on load; in CI/Docker run `make dbt-parse` first.
dbt_project.prepare_if_dev()


@dbt_assets(manifest=dbt_project.manifest_path)
def gbfs_dbt_models(context: AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    yield from dbt.cli(["build"], context=context).stream()
