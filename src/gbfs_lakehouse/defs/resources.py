from datetime import UTC, datetime
from pathlib import Path

import httpx
from dagster import ConfigurableResource

from gbfs_lakehouse import synthetic
from gbfs_lakehouse.config import Settings, SystemConfig, load_systems
from gbfs_lakehouse.gbfs.client import GbfsClient


class GbfsSource(ConfigurableResource):
    """Where snapshots come from: live operators, or the offline synthetic system."""

    mode: str = "live"  # "live" | "synthetic"
    systems_file: str = str(Settings.from_env().systems_file)

    def systems(self) -> list[SystemConfig]:
        if self.mode == "synthetic":
            return [
                SystemConfig(
                    id="synthetic",
                    name="Synthetic Grenoble",
                    discovery_url=synthetic.DISCOVERY_URL,
                )
            ]
        return load_systems(Path(self.systems_file))

    def client(self) -> GbfsClient:
        if self.mode == "synthetic":
            transport = synthetic.make_transport(lambda: datetime.now(UTC))
            return GbfsClient(httpx.Client(transport=transport), backoff_seconds=0)
        return GbfsClient()


class Lake(ConfigurableResource):
    lake_dir: str = str(Settings.from_env().lake_dir)

    @property
    def path(self) -> Path:
        return Path(self.lake_dir)
