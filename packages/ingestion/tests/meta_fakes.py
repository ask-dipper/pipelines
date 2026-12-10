"""An offline fake of Meta's Graph API v27.0 for the Meta Ads tests."""

import json
from datetime import UTC, datetime
from typing import cast
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
import requests
from requests.hooks import dispatch_hook

from analytics_ingestion.meta_ads.graph import MetaApiError
from tests.source_environment import ACCOUNT

Row = dict[str, object]
# What the fake answers for each breakdown Meta is asked for.
BREAKDOWN_VALUES = {
    "age": "25-34",
    "gender": "female",
    "publisher_platform": "instagram",
    "platform_position": "instagram_reels",
    "device_platform": "mobile_app",
    "hourly_stats_aggregated_by_advertiser_time_zone": "13:00:00 - 13:59:59",
}


def freeze_meta_clock(monkeypatch: pytest.MonkeyPatch, at: datetime) -> None:
    """Freeze ``meta_ads.source.datetime.now(UTC)`` at ``at`` for retention checks."""

    class Frozen(datetime):
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            assert tz is UTC
            return at

    monkeypatch.setattr("analytics_ingestion.meta_ads.source.datetime", Frozen)


def meta_error(raised: BaseException) -> MetaApiError:
    """dlt wraps a resource's error; Dagster shows the whole chain."""
    error: BaseException | None = raised
    while error is not None and not isinstance(error, MetaApiError):
        error = error.__cause__
    assert error is not None, f"no Meta error in {raised!r}"
    return error


def decoded(text: str) -> object:
    return cast(object, json.loads(text))


def updated(row: Row) -> int:
    """A row's ``updated_time``, Meta's spelling, in unix seconds."""
    stamp = datetime.strptime(str(row["updated_time"]), "%Y-%m-%dT%H:%M:%S%z")
    return int(stamp.timestamp())


def filtered(rows: list[Row], filtering: str) -> list[Row]:
    """The rows Meta's ``updated_time`` or ``id`` filtering keeps."""
    kept = rows
    for rule in cast(list[dict[str, object]], decoded(filtering)):
        if rule["field"] == "id" and rule["operator"] == "IN":
            wanted = set(cast(list[str], rule["value"]))
            kept = [row for row in kept if str(row.get("id")) in wanted]
            continue
        if rule["field"] != "updated_time":
            continue
        bound = cast(int, rule["value"])
        if rule["operator"] == "GREATER_THAN":
            kept = [row for row in kept if updated(row) > bound]
        else:
            kept = [row for row in kept if updated(row) < bound]
    return kept


def unreadable(node_id: str) -> str:
    return json.dumps(
        {
            "error": {
                "message": (
                    f"Unsupported get request. Object with ID '{node_id}' "
                    "does not exist."
                ),
                "code": 100,
                "error_subcode": 33,
            }
        }
    )


class Meta(requests.Session):
    """Answers Graph API v27.0 reads for one ad account from memory.

    Each edge returns ``page_size`` rows per page and links the next page with
    an ``after`` cursor, as Meta does. Edge rows are filtered on
    ``updated_time`` or ``id`` (``IN``) and insights rows to the requested
    ``time_range``; ``adimages`` answers the ``hashes`` asked for. ``objects``
    answers direct node lookups by id at the root, returning code 100 / subcode
    33 when an id is missing, as Meta does. ``errors`` maps an edge to a
    response that replaces it."""

    def __init__(
        self,
        edges: dict[str, list[Row]] | None = None,
        *,
        objects: dict[str, Row] | None = None,
        page_size: int = 2,
        errors: dict[str, tuple[int, str]] | None = None,
    ) -> None:
        super().__init__()
        self.edges = edges or {}
        self.objects = objects or {}
        self.page_size = page_size
        self.errors = errors or {}
        self.requests: list[requests.PreparedRequest] = []

    def lookups(self) -> list[str]:
        """The node id of each direct object lookup, in order."""
        found: list[str] = []
        for r in self.requests:
            path = urlsplit(r.url or "").path.removeprefix("/v27.0/").strip("/")
            if path and not path.startswith(ACCOUNT):
                found.append(path)
        return found

    def query(self, edge: str) -> list[dict[str, list[str]]]:
        return [
            parse_qs(urlsplit(r.url or "").query)
            for r in self.requests
            if urlsplit(r.url or "").path == f"/v27.0/{ACCOUNT}/{edge}"
        ]

    def send(self, request: requests.PreparedRequest, **_: object) -> requests.Response:
        self.requests.append(request)
        url = urlsplit(request.url or "")
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/v27.0/":
            return reply(
                request,
                json.dumps(
                    {
                        "error": {
                            "message": (
                                "The ids query parameter is deprecated in v26.0+."
                            ),
                            "code": 100,
                        }
                    }
                ),
                400,
            )
        rel = url.path.removeprefix("/v27.0/").strip("/")
        if rel and not rel.startswith(ACCOUNT):
            return self.lookup(request, rel)
        edge = url.path.removeprefix(f"/v27.0/{ACCOUNT}").strip("/")
        if edge in self.errors:
            status, error = self.errors[edge]
            return reply(request, error, status)
        if not edge:
            return reply(
                request,
                json.dumps(
                    {
                        "id": ACCOUNT,
                        "account_id": "1234",
                        "name": "Fixture account",
                        "currency": "USD",
                        "timezone_name": "America/Los_Angeles",
                        "account_status": 1,
                        "owner": "not requested",
                    }
                ),
            )
        rows = self.edges.get(edge, [])
        if "filtering" in query and edge != "insights":
            rows = filtered(rows, query["filtering"])
        if "hashes" in query:
            hashes = cast(list[str], decoded(query["hashes"]))
            rows = [row for row in rows if row["hash"] in hashes]
        if edge == "insights":
            window = cast(dict[str, str], decoded(query["time_range"]))
            split = (
                query.get("breakdowns", "").split(",") if "breakdowns" in query else []
            )
            rows = [
                r | {name: BREAKDOWN_VALUES[name] for name in split}
                for r in rows
                if window["since"] <= str(r["date_start"]) <= window["until"]
            ]
        start = int(query.get("after", "0"))
        paging: dict[str, str] = {}
        if start + self.page_size < len(rows):
            following = {**query, "after": str(start + self.page_size)}
            paging["next"] = (
                f"https://graph.facebook.com{url.path}?{urlencode(following)}"
            )
        page = {"data": rows[start : start + self.page_size], "paging": paging}
        return reply(request, json.dumps(page))

    def lookup(
        self, request: requests.PreparedRequest, node_id: str
    ) -> requests.Response:
        if node_id not in self.objects:
            return reply(request, unreadable(node_id), 400)
        return reply(request, json.dumps(self.objects[node_id]))


def reply(
    request: requests.PreparedRequest, body: str, status: int = 200
) -> requests.Response:
    response = requests.Response()
    response.status_code = status
    response.request = request
    response.url = request.url or ""
    response._content = body.encode()  # pyright: ignore[reportPrivateUsage]  # requests has no public setter for a response body.
    # A real session runs the request's response hooks inside send.
    return dispatch_hook("response", request.hooks, response)
