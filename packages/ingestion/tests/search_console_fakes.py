"""An offline Search Console API behind dlt's own HTTP session.

``FakeSearchConsole`` answers the Search Analytics ``query`` method, the
property and its sitemaps through the ``throttled_adapter`` fixture. A query
answers ``rows_per_day`` rows for each day from ``startDate`` to ``endDate``,
each dimension's key named after it, such as ``query-0``, and pages them by
``startRow`` and ``rowLimit``. A page past the end has no ``rows`` key, as the
live API sends.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import cast
from urllib.parse import unquote, urlsplit

import requests

from tests.conftest import ThrottledAdapter

HOST = "www.googleapis.com"
SITE_URL = "sc-domain:example.com"
SITE_PATH = "/webmasters/v3/sites/sc-domain%3Aexample.com"
TOKEN = "fixture-access-token"


@dataclass
class FakeSearchConsole:
    rows_per_day: int = 3
    asked: list[dict[str, object]] = field(default_factory=list)
    paths: list[str] = field(default_factory=list)
    tokens: set[str] = field(default_factory=set)
    sitemaps: list[dict[str, object]] = field(
        default_factory=lambda: [
            {
                "path": "https://example.com/sitemap.xml",
                "type": "sitemap",
                "isSitemapsIndex": False,
                "isPending": False,
                "lastSubmitted": "2026-07-01T12:00:00.000Z",
                "lastDownloaded": "2026-07-20T08:30:00.000Z",
                "warnings": "0",
                "errors": "2",
                "contents": [{"type": "web", "submitted": "120", "indexed": "0"}],
            }
        ]
    )

    def install(self, adapter: ThrottledAdapter) -> FakeSearchConsole:
        _ = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        path = urlsplit(request.url or "").path
        self.paths.append(path)
        self.tokens.add(str(request.headers.get("Authorization")))
        if path == SITE_PATH:
            assert request.method == "GET"
            return json.dumps(
                {"siteUrl": SITE_URL, "permissionLevel": "siteRestrictedUser"}
            )
        if path == f"{SITE_PATH}/sitemaps":
            return json.dumps({"sitemap": self.sitemaps} if self.sitemaps else {})
        assert path == f"{SITE_PATH}/searchAnalytics/query", unquote(path)
        assert request.method == "POST"
        body = cast(dict[str, object], json.loads(cast(bytes, request.body)))
        self.asked.append(body)
        rows = self.rows(body)
        start = cast(int, body.get("startRow", 0))
        limit = cast(int, body["rowLimit"])
        page = rows[start : start + limit]
        return json.dumps({"rows": page} if page else {})

    def rows(self, body: dict[str, object]) -> list[dict[str, object]]:
        dimensions = cast(list[str], body.get("dimensions", []))
        first = date.fromisoformat(cast(str, body["startDate"]))
        last = date.fromisoformat(cast(str, body["endDate"]))
        found: list[dict[str, object]] = []
        day = first
        while day <= last:
            for number in range(self.rows_per_day):
                keys = [
                    day.isoformat() if name == "date" else f"{name}-{number}"
                    for name in dimensions
                ]
                found.append(
                    {
                        "keys": keys,
                        "clicks": float(number),
                        "impressions": 10.0 * (number + 1),
                        "ctr": number / (10.0 * (number + 1)),
                        "position": 1.5 + number,
                    }
                )
            day += timedelta(days=1)
        return found

    def bodies(self, dimensions: list[str]) -> list[dict[str, object]]:
        """The query bodies asked with exactly these dimensions."""
        return [body for body in self.asked if body.get("dimensions") == dimensions]
