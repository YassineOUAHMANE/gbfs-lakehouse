from __future__ import annotations

import json
import os
from collections.abc import Callable, Iterator
from pathlib import Path

import httpx
import pytest

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(autouse=True)
def isolated_data_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Every test gets its own lake + warehouse; nothing touches ./data."""
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LAKE_DIR", str(tmp_path / "lake"))
    monkeypatch.setenv("WAREHOUSE_PATH", str(tmp_path / "warehouse.duckdb"))
    yield tmp_path


def load_fixture(name: str) -> dict[str, object]:
    data: dict[str, object] = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    return data


@pytest.fixture
def velib_transport() -> Callable[..., httpx.MockTransport]:
    """Serve the Vélib' fixtures; `overrides` maps a path to a status code or payload."""

    def factory(overrides: dict[str, object] | None = None) -> httpx.MockTransport:
        overrides = overrides or {}

        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path in overrides:
                value = overrides[path]
                if isinstance(value, int):
                    return httpx.Response(value)
                return httpx.Response(200, json=value)
            fixture = FIXTURES / "velib" / path.lstrip("/")
            if fixture.exists():
                return httpx.Response(200, content=fixture.read_bytes())
            return httpx.Response(404)

        return httpx.MockTransport(handler)

    return factory


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    if os.environ.get("SKIP_E2E") == "1":
        skip = pytest.mark.skip(reason="SKIP_E2E=1")
        for item in items:
            if "e2e" in item.keywords:
                item.add_marker(skip)
