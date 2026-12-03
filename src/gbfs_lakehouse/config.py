"""Runtime settings, read from environment variables with sane local defaults."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import BaseModel, Field, HttpUrl

# Repo root (overridable so a non-editable install, e.g. in Docker, can find dbt/ and config/).
PROJECT_ROOT = Path(os.environ.get("GBFS_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
DBT_PROJECT_DIR = PROJECT_ROOT / "dbt"


class SystemConfig(BaseModel):
    """One bike-share system to ingest."""

    id: str = Field(pattern=r"^[a-z0-9][a-z0-9_-]*$")
    name: str
    discovery_url: HttpUrl


class SystemsFile(BaseModel):
    systems: list[SystemConfig]


def load_systems(path: Path) -> list[SystemConfig]:
    with path.open(encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    systems = SystemsFile.model_validate(raw).systems
    ids = [s.id for s in systems]
    if len(ids) != len(set(ids)):
        raise ValueError(f"duplicate system ids in {path}: {ids}")
    return systems


@dataclass(frozen=True)
class Settings:
    lake_dir: Path
    warehouse_path: Path
    systems_file: Path

    @classmethod
    def from_env(cls) -> Settings:
        data_dir = Path(os.environ.get("DATA_DIR", PROJECT_ROOT / "data")).resolve()
        return cls(
            lake_dir=Path(os.environ.get("LAKE_DIR", data_dir / "lake")).resolve(),
            warehouse_path=Path(
                os.environ.get("WAREHOUSE_PATH", data_dir / "warehouse.duckdb")
            ).resolve(),
            systems_file=Path(
                os.environ.get("SYSTEMS_FILE", PROJECT_ROOT / "config" / "systems.yml")
            ).resolve(),
        )

    def export_for_dbt(self) -> None:
        """dbt reads LAKE_DIR / WAREHOUSE_PATH through env_var() in its YAML files."""
        os.environ["LAKE_DIR"] = str(self.lake_dir)
        os.environ["WAREHOUSE_PATH"] = str(self.warehouse_path)
