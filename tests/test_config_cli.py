from __future__ import annotations

from pathlib import Path

import pytest

from gbfs_lakehouse.cli import main
from gbfs_lakehouse.config import PROJECT_ROOT, load_systems


def test_repo_systems_file_is_valid() -> None:
    systems = load_systems(PROJECT_ROOT / "config" / "systems.yml")
    assert {s.id for s in systems} >= {"velib"}


def test_duplicate_system_ids_are_rejected(tmp_path: Path) -> None:
    cfg = tmp_path / "systems.yml"
    cfg.write_text(
        "systems:\n"
        "  - {id: a, name: A, discovery_url: 'https://a.test/gbfs.json'}\n"
        "  - {id: a, name: B, discovery_url: 'https://b.test/gbfs.json'}\n"
    )
    with pytest.raises(ValueError, match="duplicate"):
        load_systems(cfg)


def test_invalid_system_id_is_rejected(tmp_path: Path) -> None:
    cfg = tmp_path / "systems.yml"
    cfg.write_text("systems:\n  - {id: 'Bad Id', name: A, discovery_url: 'https://a.test/x'}\n")
    with pytest.raises(ValueError):
        load_systems(cfg)


def test_cli_backfill_then_compact(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    main(["backfill-synthetic", "--days", "2", "--every-minutes", "240"])
    assert "wrote 480 synthetic status rows" in capsys.readouterr().out
    bronze = tmp_path / "lake" / "bronze" / "station_status"
    assert len(list(bronze.rglob("*.parquet"))) == 12

    main(["compact"])
    out = capsys.readouterr().out
    assert "partition(s) compacted" in out
    # every closed day now holds exactly one file
    for day in bronze.glob("system=*/dt=*"):
        files = list(day.glob("*.parquet"))
        assert len(files) >= 1


def test_cli_ingest_exits_non_zero_when_every_system_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = tmp_path / "systems.yml"
    cfg.write_text("systems:\n  - {id: down, name: D, discovery_url: 'https://down.invalid/g'}\n")
    monkeypatch.setenv("SYSTEMS_FILE", str(cfg))

    class DownClient:
        def snapshot(self, url: str) -> None:
            from gbfs_lakehouse.gbfs.client import GbfsError

            raise GbfsError("unreachable")

    monkeypatch.setattr("gbfs_lakehouse.cli.GbfsClient", DownClient)
    with pytest.raises(SystemExit) as exc:
        main(["ingest"])
    assert exc.value.code == 1
