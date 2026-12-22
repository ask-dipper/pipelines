"""Meta Ads through dlt's own session, so its retries and timeout apply."""

import json
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests

from analytics_ingestion.kit import windowed
from analytics_ingestion.meta_ads import graph
from analytics_ingestion.meta_ads.source import META_ADS_INSIGHTS, META_ADS_OBJECTS
from tests.conftest import ThrottledAdapter
from tests.meta_fakes import Row
from tests.source_environment import ACCOUNT
from tests.test_meta_ads import END, START, environment


def edge(request: requests.PreparedRequest) -> str:
    path = urlsplit(request.url or "").path
    return path.removeprefix(f"/v27.0/{ACCOUNT}").strip("/")


def empty(request: requests.PreparedRequest) -> str:
    """An empty page for every edge, and an ad account in UTC."""
    payload: Row = (
        {"data": []} if edge(request) else {"id": ACCOUNT, "timezone_name": "UTC"}
    )
    return json.dumps(payload)


def test_live_requests_retry_server_errors_with_a_timeout(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    statuses = {"campaigns": [503, 429, 200]}

    def status(request: requests.PreparedRequest) -> int:
        pending = statuses.get(edge(request), [])
        return pending.pop(0) if pending else 200

    timeouts = throttled_adapter("graph.facebook.com", empty, status)

    report = windowed.load(META_ADS_OBJECTS, environment(tmp_path), (START, END))

    assert report["campaigns_rows"] == 0
    assert not statuses["campaigns"]
    assert all(timeout is not None for timeout in timeouts)


@pytest.mark.parametrize(
    "fault",
    [
        (400, {"message": "Service temporarily unavailable", "code": 2}),
        (500, {"message": "An unknown error occurred", "code": 1}),
    ],
)
def test_live_requests_retry_meta_transient_errors(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, fault: tuple[int, Row]
) -> None:
    """Meta reports a passing outage as code 1 or 2, even with HTTP 400."""
    status, error = fault
    failures = [status, status]
    answered: list[int] = []

    def answer(request: requests.PreparedRequest) -> int:
        failing = edge(request) == "insights" and failures
        answered.append(failures.pop(0) if failing else 200)
        return answered[-1]

    def body(request: requests.PreparedRequest) -> str:
        # The adapter asks for the status first, then the body.
        if answered[-1] != 200:
            return json.dumps({"error": error})
        return empty(request)

    _ = throttled_adapter("graph.facebook.com", body, answer)

    report = windowed.load(
        META_ADS_INSIGHTS, environment(tmp_path), (START, END), ["ad_insights"]
    )

    assert report["ad_insights_rows"] == 0
    assert not failures


@pytest.mark.parametrize(
    ("status", "code", "limited"),
    [(403, 4, True), (403, 200, False), (429, 0, True), (500, 2, False)],
)
def test_graph_error_preserves_status_and_distinguishes_throttling(
    status: int, code: int, limited: bool, throttled_adapter: ThrottledAdapter
) -> None:
    _ = throttled_adapter(
        "graph.facebook.com", json.dumps({"error": {"code": code}}), [status]
    )
    response = requests.get("https://graph.facebook.com/", timeout=1)
    with pytest.raises(graph.MetaApiError) as error:
        graph.check(response)
    assert error.value.http_status == status
    assert isinstance(error.value, graph.MetaRateLimit) == limited
