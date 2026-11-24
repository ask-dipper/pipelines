"""An offline fake of Meta's Graph API v27.0 for the Meta Ads tests."""

import json
from typing import cast
from urllib.parse import parse_qs, urlencode, urlsplit

import requests
from requests.hooks import dispatch_hook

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


def decoded(text: str) -> object:
    value: object = json.loads(text)  # pyright: ignore[reportAny] Test JSON; asserts check its shape.
    return value


class Meta(requests.Session):
    """Answers Graph API v27.0 reads for one ad account from memory.

    Each edge returns ``page_size`` rows per page and links the next page with
    an ``after`` cursor, as Meta does. Insights rows are filtered to the
    requested ``time_range``. ``errors`` maps an edge to a response that
    replaces it."""

    def __init__(
        self,
        edges: dict[str, list[Row]] | None = None,
        *,
        page_size: int = 2,
        errors: dict[str, tuple[int, str]] | None = None,
    ) -> None:
        super().__init__()
        self.edges = edges or {}
        self.page_size = page_size
        self.errors = errors or {}
        self.requests: list[requests.PreparedRequest] = []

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
