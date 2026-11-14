"""An offline Klaviyo API behind dlt's own HTTP session.

``FakeKlaviyo`` replaces ``HTTPAdapter.send``, so requests still pass through
dlt's retry and ``Retry-After`` handling. Other hosts (dlt telemetry) get 204.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

import duckdb
import pytest
import requests
from requests.adapters import HTTPAdapter

KEY = "pk_fixture"
SEEN = datetime(2026, 11, 13, 12, 0, tzinfo=UTC)
Resource = dict[str, object]


class FakeKlaviyo:
    """Serves ``GET /api/<path>`` from pages of JSON:API resource objects.

    ``failures`` maps a path to statuses answered, in order, before its pages.
    """

    def __init__(
        self,
        pages: dict[str, list[list[Resource]]] | None = None,
        failures: dict[str, list[int]] | None = None,
    ) -> None:
        self.pages = pages or {}
        self.failures = failures or {}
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
        if url.hostname != "a.klaviyo.com":
            response.status_code = 204
            return response
        self.requests.append(request)
        path = url.path.removeprefix("/api/")
        failures = self.failures.get(path, [])
        if failures:
            response.status_code = failures.pop(0)
            response.headers["Retry-After"] = "0"
            response._content = b'{"errors": []}'  # pyright: ignore[reportPrivateUsage]
            return response
        query = parse_qs(url.query)
        pages = self.pages.get(path, [])
        page = int(query.get("page[cursor]", ["0"])[0])
        following = None
        if page + 1 < len(pages):
            following = f"https://a.klaviyo.com/api/{path}?" + urlencode(
                {"page[cursor]": str(page + 1)}
            )
        response.status_code = 200
        response._content = json.dumps(  # pyright: ignore[reportPrivateUsage]
            {
                "data": pages[page] if pages else [],
                "links": {"self": request.url, "next": following, "prev": None},
            }
        ).encode()
        return response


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
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    (folder / "klaviyo.json").write_text(
        json.dumps({"api_key": KEY} if settings is None else settings)
    )
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    raw = root / "state/klaviyo/local/klaviyo.duckdb"
    with duckdb.connect(str(raw), read_only=True) as connection:
        return connection.execute(sql).fetchall()
