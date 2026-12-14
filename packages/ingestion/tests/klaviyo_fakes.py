"""An offline Klaviyo API behind dlt's own HTTP session.

``FakeKlaviyo`` replaces ``HTTPAdapter.send``, so requests still pass through
dlt's retry and ``Retry-After`` handling. A request to any other host fails the test.
"""

import json
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
import requests
from requests.adapters import HTTPAdapter

from tests.duckdb_reads import source_rows
from tests.source_environment import write_settings

Resource = dict[str, object]
FAILED = "Klaviyo explains a failed request here."
Failure = int | tuple[int, str]


def _keyed(path: str, query: str) -> str:
    """Pages and failures under "<path>@<metric id>" answer a filter on
    that metric."""
    filtered = parse_qs(query).get("filter", [""])[0]
    metric = re.search(r'equals\(metric_id,"(\w+)"\)', filtered)
    return f"{path}@{metric.group(1)}" if metric else path


def _failure(failure: Failure) -> tuple[int, str]:
    return failure if isinstance(failure, tuple) else (failure, FAILED)


Page = list[Resource] | dict[str, object]


class FakeKlaviyo:
    """Serves ``GET /api/<path>`` from pages of JSON:API resource objects, or
    of whole documents (``data`` and ``included``), and ``POST`` reports from
    ``reports``: the ``attributes`` each report path answers.

    ``failures`` maps a path to statuses answered, in order, before its pages,
    each alone or with the error detail Klaviyo gives. None serves a page.
    """

    def __init__(
        self,
        pages: Mapping[str, Sequence[Page]] | None = None,
        failures: dict[str, list[Failure | None]] | None = None,
        reports: Mapping[str, Mapping[str, object]] | None = None,
    ) -> None:
        self.pages = pages or {}
        self.failures = failures or {}
        self.reports = reports or {}
        self.requests: list[requests.PreparedRequest] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> "FakeKlaviyo":
        fake = self

        def send(
            _: HTTPAdapter, request: requests.PreparedRequest, **__: object
        ) -> requests.Response:
            return fake.answer(request)

        monkeypatch.setattr(HTTPAdapter, "send", send)
        return self

    def paths(self) -> list[str]:
        return [urlsplit(r.url or "").path for r in self.requests]

    def answer(self, request: requests.PreparedRequest) -> requests.Response:
        response = requests.Response()
        response.request = request
        response.url = request.url or ""
        url = urlsplit(request.url or "")
        assert url.hostname == "a.klaviyo.com"
        self.requests.append(request)
        path = _keyed(url.path.removeprefix("/api/"), url.query)
        failures = self.failures.get(path, [])
        if failures and (failure := failures.pop(0)) is not None:
            status, detail = _failure(failure)
            response.status_code = status
            response.headers["Retry-After"] = "0"
            response._content = json.dumps(  # pyright: ignore[reportPrivateUsage]  # requests has no public setter for a response body.
                {"errors": [{"status": status, "detail": detail}]}
            ).encode()
            return response
        response.status_code = 200
        if request.method == "POST":
            attributes = self.reports.get(path, {"results": [], "date_times": []})
            document: Mapping[str, object] = {
                "data": {"type": path.removesuffix("s"), "attributes": attributes}
            }
            following = None
        else:
            document, following = self.page(path, url.query)
        response._content = json.dumps(  # pyright: ignore[reportPrivateUsage]  # requests has no public setter for a response body.
            {
                **document,
                "links": {"self": request.url, "next": following, "prev": None},
            }
        ).encode()
        return response

    def page(
        self, path: str, query_text: str
    ) -> tuple[Mapping[str, object], str | None]:
        """The page a GET asks for, and the link to the next one."""
        query = parse_qs(query_text)
        if path == "profiles" and path not in self.pages and "filter" in query:
            ids = [match[1] for match in re.finditer(r'"([^"]+)"', query["filter"][0])]
            return {"data": [record("profile", key) for key in ids]}, None
        pages = self.pages.get(path, [])
        page = int(query.get("page[cursor]", ["0"])[0])
        following = None
        if page + 1 < len(pages):
            following = f"https://a.klaviyo.com/api/{path}?" + urlencode(
                {"page[cursor]": str(page + 1)}
            )
        found: Page = pages[page] if pages else []
        return (found if isinstance(found, dict) else {"data": found}), following

    def posted(self) -> list[dict[str, object]]:
        """The attributes of each report request, in order."""
        found: list[dict[str, object]] = []
        for request in self.requests:
            if request.method == "POST" and isinstance(request.body, bytes):
                document = cast(dict[str, dict[str, object]], json.loads(request.body))
                found.append(cast(dict[str, object], document["data"]["attributes"]))
        return found


def record(
    kind: str,
    identity: str,
    relationships: dict[str, str | None] | None = None,
    **attributes: object,
) -> Resource:
    return {
        "type": kind,
        "id": identity,
        "attributes": attributes,
        "relationships": {
            name: {"data": None if value is None else {"type": name, "id": value}}
            for name, value in (relationships or {}).items()
        },
    }


def metric(identity: str, name: str = "Opened Email") -> Resource:
    return record(
        "metric",
        identity,
        name=name,
        created="2024-05-01T10:00:00+00:00",
        updated="2024-05-02T10:00:00+00:00",
        integration={"id": "0rG4eQ", "name": "Klaviyo", "category": "Internal"},
    )


def account() -> Resource:
    return record(
        "account",
        "AbC123",
        test_account=False,
        contact_information={"organization_name": "Fixture Blankets"},
        industry="Apparel",
        timezone="America/Denver",
        preferred_currency="USD",
        public_api_key="AbC123",
        locale="en-US",
    )


def environment(
    root: Path, settings: dict[str, object] | None = None
) -> dict[str, str]:
    return write_settings(root, None if settings is None else {"klaviyo": settings})


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return source_rows(root, "klaviyo", sql)


# One account's pages and reports, for tests that read every table.
START = datetime(2026, 11, 10, 7, tzinfo=UTC)
END = datetime(2026, 11, 11, 7, tzinfo=UTC)
WINDOW = (START, END)
DEFINITIONS = {
    "account",
    "metrics",
    "custom_metrics",
    "mapped_metrics",
    "campaigns",
    "campaign_messages",
    "flows",
    "lists",
    "segments",
    "list_members",
    "segment_members",
    "campaign_values",
    "profile_ids",
}
ACTIVITY = {"events", "event_attributions", "profiles", "flow_daily"}


def event(
    identity: str, attributions: list[str], metric: str = "PO1", profile: str = "P1"
) -> dict[str, object]:
    found = record(
        "event",
        identity,
        {"metric": metric, "profile": profile},
        datetime="2026-11-10T12:00:00+00:00",
        uuid=f"uuid-{identity}",
        event_properties={"$value": 42.5, "OrderId": "1001"},
    )
    relationships = found["relationships"]
    assert isinstance(relationships, dict)
    relationships["attributions"] = {
        "data": [{"type": "attribution", "id": a} for a in attributions]
    }
    return found


def attribution(identity: str, event_id: str) -> dict[str, object]:
    return record(
        "attribution",
        identity,
        {
            "event": event_id,
            "attributed-event": "E0",
            "flow": "F1",
            "flow-message": "FM1",
            "campaign": None,
        },
    )


CAMPAIGNS: Page = {
    "data": [
        {
            **record("campaign", "C1", definition={"name": "Launch"}),
            "relationships": {
                "campaign-messages": {
                    "data": [{"type": "campaign-message", "id": "CM1"}]
                }
            },
        }
    ],
    "included": [record("campaign-message", "CM1", definition={"name": "Email"})],
}
PAGES: dict[str, list[Page]] = {
    "accounts": [[account()]],
    "metrics": [[metric("M1"), metric("M2")], [metric("M3")]],
    "mapped-metrics": [
        [
            record("mapped-metric", "revenue", {"metric": "M3"}),
            record("mapped-metric", "added_to_cart", {"metric": None}),
        ]
    ],
    "campaigns": [CAMPAIGNS],
    "lists": [[record("list", "L1", name="Newsletter")]],
    "lists/L1/profiles": [
        [
            record("profile", "P1", joined_group_at="2026-01-02T00:00:00Z"),
            record("profile", "P2", joined_group_at="2026-01-03T00:00:00Z"),
        ]
    ],
    "segments": [[record("segment", "S1", name="VIP", is_active=True)]],
    "segments/S1/profiles": [[record("profile", "P1")]],
    "events": [
        {"data": [event("E1", ["AT1"])], "included": [attribution("AT1", "E1")]},
        {"data": [event("E2", []), event("E3", [], "OE1", "P2")]},
    ],
    "profiles": [
        [
            record(
                "profile",
                "P1",
                email="a@example.com",
                updated="2026-11-10T13:00:00+00:00",
                properties={"Tier": "Gold"},
                subscriptions={"email": {"marketing": {"consent": "SUBSCRIBED"}}},
            )
        ]
    ],
}
REPORTS: dict[str, dict[str, object]] = {
    "campaign-values-reports": {
        "results": [
            {
                "groupings": {
                    "campaign_id": "C1",
                    "campaign_message_id": "CM1",
                    "send_channel": "email",
                },
                "statistics": {"recipients": 100, "conversion_value": 42.5},
            }
        ]
    },
    "flow-series-reports": {
        "date_times": ["2026-11-10T00:00:00-07:00", "2026-11-11T00:00:00-07:00"],
        "results": [
            {
                "groupings": {
                    "flow_id": "F1",
                    "flow_message_id": "FM1",
                    "send_channel": "email",
                    "flow_name": "Welcome",
                    "flow_message_name": "Welcome email",
                },
                "statistics": {"recipients": [10, 20], "conversions": [1, 0]},
            }
        ],
    },
}


def fake(monkeypatch: pytest.MonkeyPatch, **pages: list[Page]) -> FakeKlaviyo:
    return FakeKlaviyo({**PAGES, **pages}, reports=REPORTS).install(monkeypatch)


def query(klaviyo: FakeKlaviyo, path: str) -> dict[str, list[str]]:
    return next(
        parse_qs(urlsplit(r.url or "").query)
        for r in klaviyo.requests
        if urlsplit(r.url or "").path == path
    )
