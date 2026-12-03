from __future__ import annotations

from collections.abc import Callable

import httpx
import pytest

from gbfs_lakehouse.gbfs.client import GbfsClient, GbfsError

DISCOVERY = "https://velib.test/gbfs.json"


def client_for(transport: httpx.MockTransport) -> GbfsClient:
    return GbfsClient(httpx.Client(transport=transport), backoff_seconds=0)


def test_snapshot_from_velib_fixtures(velib_transport: Callable[..., httpx.MockTransport]) -> None:
    snap = client_for(velib_transport()).snapshot(DISCOVERY)
    assert snap.system.timezone == "Europe/Paris"
    assert len(snap.information.records) == 3
    assert len(snap.status.records) == 3


def test_discovery_prefers_french_then_english() -> None:
    payload = {
        "data": {
            "de": {"feeds": []},
            "en": {"feeds": [{"name": n, "url": f"https://x/{n}-en"} for n in _REQUIRED]},
            "fr": {"feeds": [{"name": n, "url": f"https://x/{n}-fr"} for n in _REQUIRED]},
        }
    }
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    urls = client_for(transport).discover(DISCOVERY)
    assert urls["station_status"].endswith("-fr")


def test_discovery_v3_has_no_language_level() -> None:
    payload = {"data": {"feeds": [{"name": n, "url": f"https://x/{n}"} for n in _REQUIRED]}}
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    assert set(client_for(transport).discover(DISCOVERY)) == set(_REQUIRED)


def test_missing_required_feed_is_an_error() -> None:
    payload = {"data": {"en": {"feeds": [{"name": "station_status", "url": "https://x/s"}]}}}
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=payload))
    with pytest.raises(GbfsError, match="missing required feeds"):
        client_for(transport).discover(DISCOVERY)


def test_retries_transient_errors_then_succeeds() -> None:
    calls = {"n": 0}

    def handler(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(503)
        return httpx.Response(200, json={"ok": True})

    assert client_for(httpx.MockTransport(handler)).get_json("https://x/") == {"ok": True}
    assert calls["n"] == 3


def test_does_not_retry_client_errors() -> None:
    calls = {"n": 0}

    def handler(_: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(404)

    with pytest.raises(GbfsError):
        client_for(httpx.MockTransport(handler)).get_json("https://x/")
    assert calls["n"] == 1


def test_gives_up_after_max_attempts() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        raise httpx.ConnectError("down", request=request)

    with pytest.raises(GbfsError, match="failed after retries"):
        client_for(httpx.MockTransport(handler)).get_json("https://x/")
    assert calls["n"] == 4


def test_rejects_non_object_json() -> None:
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json=[1, 2]))
    with pytest.raises(GbfsError, match="JSON object"):
        client_for(transport).get_json("https://x/")


_REQUIRED = ("system_information", "station_information", "station_status")
