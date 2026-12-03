"""HTTP client for GBFS auto-discovery and feed retrieval, with retries and backoff."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import httpx

from gbfs_lakehouse.gbfs.models import (
    ParsedFeed,
    StationInformation,
    StationStatus,
    SystemInformation,
    parse_station_feed,
)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
REQUIRED_FEEDS = ("system_information", "station_information", "station_status")


class GbfsError(RuntimeError):
    """Raised when a system cannot be ingested (discovery failed, feed missing...)."""


@dataclass(frozen=True)
class Snapshot:
    """Everything we fetched from one system in one poll."""

    system: SystemInformation
    information: ParsedFeed[StationInformation]
    status: ParsedFeed[StationStatus]


class GbfsClient:
    def __init__(
        self,
        http: httpx.Client | None = None,
        *,
        max_attempts: int = 4,
        backoff_seconds: float = 0.5,
        preferred_languages: tuple[str, ...] = ("fr", "en"),
    ) -> None:
        self._http = http or httpx.Client(
            timeout=httpx.Timeout(10.0), headers={"User-Agent": "gbfs-lakehouse/0.1"}
        )
        self._max_attempts = max_attempts
        self._backoff = backoff_seconds
        self._languages = preferred_languages

    def get_json(self, url: str) -> dict[str, Any]:
        last_exc: Exception | None = None
        for attempt in range(1, self._max_attempts + 1):
            try:
                resp = self._http.get(url)
                if resp.status_code in RETRYABLE_STATUS:
                    raise httpx.HTTPStatusError(
                        f"retryable status {resp.status_code}", request=resp.request, response=resp
                    )
                resp.raise_for_status()
                body = resp.json()
                if not isinstance(body, dict):
                    raise GbfsError(f"{url} did not return a JSON object")
                return body
            except (httpx.TransportError, httpx.HTTPStatusError) as exc:
                retryable = isinstance(exc, httpx.TransportError) or (
                    exc.response.status_code in RETRYABLE_STATUS
                )
                last_exc = exc
                if not retryable or attempt == self._max_attempts:
                    break
                time.sleep(self._backoff * 2 ** (attempt - 1))
        raise GbfsError(f"GET {url} failed after retries: {last_exc}") from last_exc

    def discover(self, discovery_url: str) -> dict[str, str]:
        """Return {feed_name: url} from a gbfs.json (v1/v2 are keyed by language, v3 is not)."""
        data = self.get_json(discovery_url).get("data", {})
        if "feeds" in data:  # v3
            feeds = data["feeds"]
        else:
            lang = next((lg for lg in self._languages if lg in data), next(iter(data), None))
            if lang is None:
                raise GbfsError(f"no feeds advertised by {discovery_url}")
            feeds = data[lang]["feeds"]
        urls = {f["name"]: f["url"] for f in feeds}
        missing = [f for f in REQUIRED_FEEDS if f not in urls]
        if missing:
            raise GbfsError(f"{discovery_url} is missing required feeds: {missing}")
        return urls

    def snapshot(self, discovery_url: str) -> Snapshot:
        urls = self.discover(discovery_url)
        sys_payload = self.get_json(urls["system_information"])
        if not isinstance(sys_payload.get("data"), dict):
            raise GbfsError(f"{urls['system_information']} has no 'data' object")
        system = SystemInformation.model_validate(sys_payload["data"])
        return Snapshot(
            system=system,
            information=parse_station_feed(
                self.get_json(urls["station_information"]),
                StationInformation,
                "station_information",
            ),
            status=parse_station_feed(
                self.get_json(urls["station_status"]), StationStatus, "station_status"
            ),
        )

    def close(self) -> None:
        self._http.close()
