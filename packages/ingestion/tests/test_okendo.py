"""Okendo reads every review of every status and replaces the table."""

import base64
import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import dagster as dg
import pytest
import requests

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.okendo.source import OKENDO, TABLES
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import OKENDO_KEY, OKENDO_USER, write_settings

JOB_NAME = "okendo_load"
build_definitions = for_source("okendo")

HOST = "api.okendo.io"
START = datetime(2026, 11, 1, tzinfo=UTC)
END = datetime(2026, 11, 2, tzinfo=UTC)
DATABASE = "state/okendo/local/okendo.duckdb"
Review = dict[str, object]


class FakeOkendo:
    """Okendo's ``GET /enterprise/reviews``, one status at a time, paged by a
    ``nextUrl`` relative to ``/enterprise``, as the live API answers."""

    def __init__(self, reviews: dict[str, list[list[Review]]]) -> None:
        self.reviews = reviews
        self.asked: list[requests.PreparedRequest] = []

    def install(self, adapter: ThrottledAdapter) -> "FakeOkendo":
        _ = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        self.asked.append(request)
        assert urlsplit(request.url or "").path == "/enterprise/reviews"
        asked = query(request)
        [status] = asked["status"]
        pages = self.reviews.get(status, [])
        page = int(asked.get("lastEvaluated", ["0"])[0])
        body: dict[str, object] = {"reviews": pages[page] if pages else []}
        if page + 1 < len(pages):
            body["nextUrl"] = (
                f"/reviews?limit=100&orderBy=date%20asc&status={status}"
                f"&lastEvaluated={page + 1}"
            )
        return json.dumps(body)


def query(request: requests.PreparedRequest) -> dict[str, list[str]]:
    return parse_qs(urlsplit(request.url or "").query)


def review(review_id: str, status: str = "approved", **more: object) -> Review:
    return {
        "subscriberId": OKENDO_USER,
        "reviewId": review_id,
        "productId": "shopify-123",
        "productName": "Original Blanket",
        "variantId": "456",
        "status": status,
        "rating": 5,
        "title": "Soft",
        "body": "So soft.",
        "dateCreated": "2026-11-01T08:00:00.000Z",
        "helpfulCount": 2,
        "unhelpfulCount": 0,
        "isRecommended": True,
        "tags": ["gift"],
        "media": [{"type": "image", "fullSizeUrl": "https://example.com/a.jpg"}],
        "order": {"orderId": "789", "orderNumber": "#1001"},
        "reviewer": {
            "name": "A Buyer",
            "displayName": "A.",
            "email": "buyer@example.com",
            "isVerified": True,
            "location": {"country": {"code": "US", "name": "United States"}},
        },
        **more,
    }


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_load_reads_every_page_of_every_status(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    okendo = FakeOkendo(
        {
            "approved": [[review("a1"), review("a2")], [review("a3")]],
            "pending": [[review("p1", "pending")]],
            "rejected": [],
        }
    ).install(throttled_adapter)

    report = load(OKENDO, write_settings(tmp_path), (START, END))

    assert report["reviews_rows"] == 4
    assert sorted(
        (query(asked)["status"][0], query(asked).get("lastEvaluated", []))
        for asked in okendo.asked
    ) == [
        ("approved", []),
        ("approved", ["1"]),
        ("pending", []),
        ("rejected", []),
    ]
    first = okendo.asked[0]
    assert query(first)["limit"] == ["100"]
    assert query(first)["orderBy"] == ["date asc"]
    assert first.headers["okendo-api-version"] == "2025-02-01"
    basic = base64.b64encode(f"{OKENDO_USER}:{OKENDO_KEY}".encode()).decode()
    assert first.headers["Authorization"] == f"Basic {basic}"
    assert rows(
        tmp_path, "select review_id, status from raw_okendo.reviews order by review_id"
    ) == [("a1", "approved"), ("a2", "approved"), ("a3", "approved"), ("p1", "pending")]


def test_objects_flatten_lists_stay_json_and_undeclared_fields_drop(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeOkendo(
        {"approved": [[review("a1", secretField="x", reviewer={"name": "B"})]]}
    ).install(throttled_adapter)

    _ = load(OKENDO, write_settings(tmp_path), (START, END))

    [found] = rows(
        tmp_path,
        "select rating, date_created, is_recommended, order__order_id, "
        "reviewer__name, tags, media from raw_okendo.reviews",
    )
    rating, created, recommended, order, name, tags, media = found
    assert (rating, created, recommended, order, name) == (
        5,
        datetime(2026, 11, 1, 8, tzinfo=UTC),
        True,
        "789",
        "B",
    )
    assert json.loads(str(tags)) == ["gift"]
    assert json.loads(str(media))[0]["type"] == "image"
    names = {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_schema = 'raw_okendo' and table_name = 'reviews'",
        )
    }
    assert "secret_field" not in names
    tables = {
        str(name)
        for (name,) in rows(
            tmp_path,
            "select table_name from information_schema.tables "
            "where table_schema = 'raw_okendo'",
        )
    }
    assert not any(table.startswith("reviews__") for table in tables)


def test_each_load_replaces_the_reviews_so_deleted_ones_leave(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    okendo = FakeOkendo(
        {
            "approved": [[review("a1"), review("a2")]],
            "pending": [[review("p1", "pending")]],
        }
    ).install(throttled_adapter)
    env = write_settings(tmp_path)
    _ = load(OKENDO, env, (START, END))

    # p1 approved, a2 deleted.
    okendo.reviews = {"approved": [[review("a1"), review("p1")]]}
    _ = load(OKENDO, env, (START, END))

    assert rows(
        tmp_path, "select review_id, status from raw_okendo.reviews order by review_id"
    ) == [("a1", "approved"), ("p1", "approved")]


def test_requests_retry_rate_limits(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    body = json.dumps({"reviews": []})
    timeouts = throttled_adapter(HOST, body, [429, 200, 200, 200])

    report = load(OKENDO, write_settings(tmp_path), (START, END))

    assert report["reviews_rows"] == 0
    assert len(timeouts) == 4


@pytest.mark.parametrize(
    "settings",
    [
        {"api_key": OKENDO_KEY},
        {"user_id": OKENDO_USER},
        {"user_id": "not-a-uuid", "api_key": OKENDO_KEY},
    ],
)
def test_settings_are_checked_before_any_request(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, settings: dict[str, object]
) -> None:
    okendo = FakeOkendo({"approved": [[review("a1")]]}).install(throttled_adapter)
    env = write_settings(tmp_path, {"okendo": settings})

    with pytest.raises(ValueError, match="okendo.json"):
        _ = load(OKENDO, env, (START, END))
    assert not okendo.asked


def test_the_manifest_declares_one_snapshot_of_reviews() -> None:
    [table] = TABLES
    assert (table.name, table.primary_key, table.window_field) == (
        "reviews",
        ("review_id",),
        None,
    )


def test_one_snapshot_asset_in_one_startable_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    body = "sources:\n  okendo: {}\n"
    loaded = build_definitions(
        client(monkeypatch, tmp_path, body), write_settings(tmp_path)
    )

    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/dataset"] == "raw_okendo"
    assert {
        key.to_user_string()
        for asset in loaded.assets or []
        if isinstance(asset, dg.AssetsDefinition)
        for key in asset.keys
    } == {"raw/okendo/reviews"}
    assert loaded.schedules is None


def test_a_schedule_block_adds_a_stopped_daily_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    body = "sources:\n  okendo: {schedule: {refresh: daily}}\n"
    loaded = build_definitions(
        client(monkeypatch, tmp_path, body), write_settings(tmp_path)
    )

    schedule = loaded.resolve_schedule_def("okendo_refresh_schedule")
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
