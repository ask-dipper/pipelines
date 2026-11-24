"""TikTok Ads through dlt's REST client, against an offline fake of v1.3."""

import json
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

import dagster as dg
import pytest
import requests
from requests.hooks import dispatch_hook

from analytics_ingestion.defs.tiktok_ads import build_definitions
from analytics_ingestion.kit.dagster import cron
from analytics_ingestion.tiktok_ads.source import (
    LISTINGS,
    REPORTS,
    TikTokError,
    load_tiktok_ads,
)
from tests.client_files import attach_only, client, listing, write_client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import coverage, raw_rows
from tests.source_environment import ADVERTISER, write_environment
from tests.source_environment import TIKTOK_TOKEN as TOKEN

NOW = datetime(2026, 11, 20, 9, 30, tzinfo=UTC)
Row = dict[str, object]
Report = Callable[[date, date], list[Row]]


def query(request: requests.PreparedRequest) -> dict[str, str]:
    return {k: v[0] for k, v in parse_qs(urlsplit(request.url or "").query).items()}


def endpoint(request: requests.PreparedRequest) -> str:
    return urlsplit(request.url or "").path.removeprefix("/open_api/v1.3/")


def names(text: str) -> list[str]:
    """A JSON list of names, as TikTok's report parameters hold them."""
    return cast(list[str], json.loads(text))


def nothing(_start: date, _end: date) -> list[Row]:
    return []


class TikTok(requests.Session):
    """Answers v1.3 GETs from in-memory pages; ``code`` fails every request."""

    def __init__(
        self,
        entities: dict[str, list[list[Row]]] | None = None,
        report: Report | None = None,
        page_size: int = 2,
        code: int = 0,
    ) -> None:
        super().__init__()
        self.entities = entities or {}
        self.report: Report = report or nothing
        self.page_size = page_size
        self.code = code
        self.requests: list[requests.PreparedRequest] = []

    def send(self, request: requests.PreparedRequest, **_: object) -> requests.Response:
        self.requests.append(request)
        params = query(request)
        page = int(params["page"])
        path = endpoint(request)
        if path == "report/integrated/get/":
            rows = self.report(
                date.fromisoformat(params["start_date"]),
                date.fromisoformat(params["end_date"]),
            )
            rows = [  # Audience reports add their breakdown's dimension.
                {
                    **row,
                    "dimensions": dict.fromkeys(names(params["dimensions"]), "NONE")
                    | cast(dict[str, object], row["dimensions"]),
                }
                for row in rows
            ]
            pages = [
                rows[i : i + self.page_size]
                for i in range(0, len(rows), self.page_size)
            ]
        else:
            pages = self.entities.get(path, [])
        selector = "identity_list" if path == "identity/get/" else "list"
        body: dict[str, object] = {
            "code": self.code,
            "message": "OK" if self.code == 0 else "Too many requests",
            "request_id": "fixture",
            "data": {
                selector: pages[page - 1] if page <= len(pages) else [],
                "page_info": {"page": page, "total_page": len(pages)},
            },
        }
        response = requests.Response()
        response.status_code = 200
        response.request = request
        response.url = request.url or ""
        response._content = json.dumps(body).encode()  # pyright: ignore[reportPrivateUsage]  # requests has no public setter for a response body.
        # requests.Session.send runs response hooks; so does this fake.
        return dispatch_hook("response", request.hooks, response)

    def report_ranges(self, dimension: str = "ad_id") -> list[tuple[str, str]]:
        """Days of each request of the first report with ``dimension``."""
        found = [
            query(r)
            for r in self.requests
            if endpoint(r) == "report/integrated/get/" and query(r)["page"] == "1"
        ]
        empty: dict[str, str] = {}
        first = next((q for q in found if dimension in q["dimensions"]), empty)
        same = [q for q in found if q["dimensions"] == first.get("dimensions")]
        return [(q["start_date"], q["end_date"]) for q in same]


def campaign(campaign_id: str, status: str = "ENABLE") -> Row:
    return {
        "campaign_id": campaign_id,
        "advertiser_id": ADVERTISER,
        "campaign_name": f"Campaign {campaign_id}",
        "operation_status": status,
        "budget": 50.0,
        "roas_bid": 0,  # Not kept.
    }


def ad_row(ad_id: str, day: date, spend: str = "1.50") -> Row:
    return {
        "dimensions": {"ad_id": ad_id, "stat_time_day": f"{day} 00:00:00"},
        "metrics": {"spend": spend, "impressions": "100", "clicks": "3"},
    }


def daily(*ads: str, spend: str = "1.50") -> Report:
    """One row per ad per day in every requested range."""

    def report(start: date, end: date) -> list[Row]:
        days = [start + timedelta(days=n) for n in range((end - start).days + 1)]
        return [ad_row(ad, day, spend) for day in days for ad in ads]

    return report


def environment(
    monkeypatch: pytest.MonkeyPatch,
    root: Path,
    body: str = "sources:\n  tiktok_ads:\n",
    settings: dict[str, object] | None = None,
) -> dict[str, str]:
    return write_environment(
        monkeypatch, root, body, {"tiktok_ads": settings} if settings else None
    )


SCHEDULED = """
sources:
  tiktok_ads:
    schedule: {start: "2026-01-01T00:00:00Z", refresh: daily}
"""


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / "state/tiktok_ads/local/tiktok_ads.duckdb", sql)


def test_reads_every_entity_page_and_the_recent_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tiktok = TikTok(
        entities={
            "campaign/get/": [[campaign("1"), campaign("2")], [campaign("3")]],
            "adgroup/get/": [[{"adgroup_id": "11", "campaign_id": "1"}]],
            "ad/get/": [[{"ad_id": "111", "adgroup_id": "11", "campaign_id": "1"}]],
        },
        report=daily("111"),
    )

    report = load_tiktok_ads(
        environment(monkeypatch, tmp_path), session=tiktok, now=NOW
    )

    assert report["campaigns_rows"] == 3
    assert report["ad_groups_rows"] == 1
    assert report["ads_rows"] == 1
    # Without a schedule the first run reads the lookback window up to today.
    assert (report["window_start"], report["window_end"]) == (
        "2026-11-13",
        "2026-11-20",
    )
    assert report["ad_daily_report_rows"] == 8
    first = tiktok.requests[0]
    assert urlsplit(first.url or "").hostname == "business-api.tiktok.com"
    assert first.headers["Access-Token"] == TOKEN
    assert query(first) == {
        "advertiser_id": ADVERTISER,
        "page_size": "1000",
        "page": "1",
        "filtering": '{"primary_status": "STATUS_ALL"}',
    }
    (report_request,) = [
        r for r in tiktok.requests if endpoint(r) == "report/integrated/get/"
    ][:1]
    assert query(report_request)["report_type"] == "BASIC"
    params = query(report_request)
    assert params["report_type"] == "BASIC"
    assert params["data_level"] == "AUCTION_AD"
    assert json.loads(params["dimensions"]) == ["ad_id", "stat_time_day"]
    assert "spend" in json.loads(params["metrics"])
    # Deleted ads' delivery stays in the report.
    assert json.loads(params["filtering"]) == [
        {
            "field_name": "ad_status",
            "filter_type": "IN",
            "filter_value": '["STATUS_ALL"]',
        }
    ]
    assert rows(
        tmp_path, "select campaign_id from raw_tiktok_ads.campaigns order by 1"
    ) == [("1",), ("2",), ("3",)]
    assert rows(
        tmp_path,
        "select advertiser_id, ad_id, stat_time_day, spend, impressions, likes "
        "from raw_tiktok_ads.ad_daily_report order by stat_time_day limit 1",
    ) == [(ADVERTISER, "111", "2026-11-13 00:00:00", "1.50", "100", None)]


def test_only_documented_fields_are_kept_as_text(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tiktok = TikTok(entities={"campaign/get/": [[campaign("1")]]})
    _ = load_tiktok_ads(environment(monkeypatch, tmp_path), session=tiktok, now=NOW)
    columns = {
        str(name): str(kind)
        for name, kind in rows(
            tmp_path,
            "select column_name, data_type from information_schema.columns "
            "where table_schema = 'raw_tiktok_ads' and table_name = 'campaigns'",
        )
    }
    assert "roas_bid" not in columns
    assert columns["budget"] == "VARCHAR"


def test_first_scheduled_run_starts_at_schedule_start_in_bounded_chunks(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path, SCHEDULED)
    tiktok = TikTok(report=daily("111"))

    report = load_tiktok_ads(env, session=tiktok, now=NOW)

    # 180 days from 2026-01-01; the rest waits for the next run.
    assert (report["window_start"], report["window_end"]) == (
        "2026-01-01",
        "2026-06-29",
    )
    ranges = tiktok.report_ranges()
    assert ranges[0] == ("2026-01-01", "2026-01-30")
    assert ranges[-1] == ("2026-05-31", "2026-06-29")
    assert len(ranges) == 6
    for start, end in ranges:
        assert (date.fromisoformat(end) - date.fromisoformat(start)).days < 30

    tiktok = TikTok(report=daily("111"))
    report = load_tiktok_ads(env, session=tiktok, now=NOW)
    assert (report["window_start"], report["window_end"]) == (
        "2026-06-22",
        "2026-11-20",
    )


def test_reruns_update_recent_days_without_duplicates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = load_tiktok_ads(env, session=TikTok(report=daily("111", "222")), now=NOW)
    later = NOW + timedelta(days=1)
    report = load_tiktok_ads(
        env, session=TikTok(report=daily("111", "222", spend="2.00")), now=later
    )
    # The next run re-reads the lookback before the last covered day.
    assert (report["window_start"], report["window_end"]) == (
        "2026-11-13",
        "2026-11-21",
    )
    assert rows(
        tmp_path,
        "select count(*), count(distinct (ad_id, stat_time_day)), "
        "count(*) filter (where spend = '2.00') from raw_tiktok_ads.ad_daily_report",
    ) == [(18, 18, 18)]


def test_a_future_schedule_start_reads_nothing_and_covers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    future = SCHEDULED.replace("2026-01-01", "2027-03-01")
    env = environment(monkeypatch, tmp_path, future)
    tiktok = TikTok(report=daily("111"))
    report = load_tiktok_ads(env, session=tiktok, now=NOW)
    assert report["ad_daily_report_rows"] == 0
    assert not tiktok.report_ranges()
    # Once the start arrives, the first report read begins there.
    report = load_tiktok_ads(
        env, session=TikTok(), now=datetime(2027, 3, 2, tzinfo=UTC)
    )
    assert (report["window_start"], report["window_end"]) == (
        "2027-03-01",
        "2027-03-02",
    )


def test_a_missed_cycle_catches_up_from_the_last_covered_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = load_tiktok_ads(env, session=TikTok(), now=NOW)
    report = load_tiktok_ads(env, session=TikTok(), now=NOW + timedelta(days=40))
    assert (report["window_start"], report["window_end"]) == (
        "2026-11-13",
        "2026-12-30",
    )


def test_an_in_body_error_fails_the_run_and_the_next_run_repeats_the_window(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = load_tiktok_ads(env, session=TikTok(), now=NOW)
    later = NOW + timedelta(days=3)
    with pytest.raises(Exception, match="returned code 40100") as error:
        _ = load_tiktok_ads(env, session=TikTok(code=40100), now=later)
    causes: list[BaseException] = []
    cause: BaseException | None = error.value
    while cause is not None:
        causes.append(cause)
        cause = cause.__cause__ or cause.__context__
    assert any(isinstance(c, TikTokError) for c in causes)
    assert TOKEN not in str(error.value)
    report = load_tiktok_ads(env, session=TikTok(), now=later)
    assert report["window_start"] == "2026-11-13"


def test_live_requests_retry_rate_limits_with_a_timeout(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
) -> None:
    """Without an injected session, dlt's own session retries and times out."""
    env = environment(monkeypatch, tmp_path)
    timeouts = throttled_adapter(
        "business-api.tiktok.com",
        json.dumps({"code": 0, "data": {"list": [], "page_info": {"total_page": 0}}}),
        [429],
    )

    report = load_tiktok_ads(env, now=NOW)

    assert report["campaigns_rows"] == 0
    # One retry, then each listing and one chunk of each report.
    assert len(timeouts) == 1 + len(LISTINGS) + len(REPORTS)
    assert all(timeout is not None for timeout in timeouts)


@pytest.mark.parametrize(
    "settings",
    [
        {"advertiser_id": ADVERTISER},
        {"access_token": TOKEN},
        {"access_token": TOKEN, "advertiser_id": "act_12"},
    ],
)
def test_settings_are_checked_before_any_request(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, settings: dict[str, object]
) -> None:
    tiktok = TikTok()
    with pytest.raises(ValueError, match="tiktok_ads.json"):
        _ = load_tiktok_ads(
            environment(monkeypatch, tmp_path, settings=settings),
            session=tiktok,
            now=NOW,
        )
    assert not tiktok.requests


def test_an_unlisted_source_reads_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path, "sources:\n  impact_radius:\n")
    tiktok = TikTok()
    with pytest.raises(ValueError, match="sources.tiktok_ads"):
        _ = load_tiktok_ads(env, session=tiktok, now=NOW)
    assert not tiktok.requests


def test_job_is_scheduled_only_with_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    manual = build_definitions(listing(monkeypatch, tmp_path, "tiktok_ads"), env)
    job = manual.resolve_job_def("tiktok_ads_load")
    assert job.tags["analytics/exclusive-resource"] == "tiktok-ads"
    assert manual.schedules is None

    scheduled = build_definitions(client(monkeypatch, tmp_path, SCHEDULED), env)
    (timer,) = scheduled.schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.name == "tiktok_ads_refresh_schedule"
    assert timer.job_name == "tiktok_ads_load"
    assert timer.cron_schedule == cron("daily", timer.name)


def test_every_raw_table_and_column_is_described(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tiktok = TikTok(entities={"campaign/get/": [[campaign("1")]]}, report=daily("111"))
    _ = load_tiktok_ads(environment(monkeypatch, tmp_path), session=tiktok, now=NOW)
    pipeline = attach_only(tmp_path / "state/tiktok_ads/local")
    tables = pipeline.default_schema.data_tables()
    assert {t.get("name") for t in tables} == {
        *LISTINGS,
        *REPORTS,
        "ads__image_ids",
    }
    for table in tables:
        assert str(table.get("description", "")).strip(), table.get("name")
        for name, column in table.get("columns", {}).items():
            if not name.startswith("_dlt_"):
                assert str(column.get("description", "")).strip(), name


def test_later_runs_never_read_before_the_schedule_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recent = SCHEDULED.replace("2026-01-01", "2026-11-18")
    env = environment(monkeypatch, tmp_path, recent)
    _ = load_tiktok_ads(env, session=TikTok(), now=NOW)
    tiktok = TikTok()
    report = load_tiktok_ads(env, session=tiktok, now=NOW + timedelta(days=1))
    assert (report["window_start"], report["window_end"]) == (
        "2026-11-18",
        "2026-11-21",
    )
    assert tiktok.report_ranges() == [("2026-11-18", "2026-11-21")]


def test_today_is_the_reporting_time_zone_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path)
    _ = write_client(
        monkeypatch, tmp_path, "sources:\n  tiktok_ads:\n", zone="America/Los_Angeles"
    )
    # 03:00 UTC on 21 November is still 20 November in Los Angeles.
    late = datetime(2026, 11, 21, 3, 0, tzinfo=UTC)
    report = load_tiktok_ads(env, session=TikTok(), now=late)
    assert (report["window_start"], report["window_end"]) == (
        "2026-11-13",
        "2026-11-20",
    )


def test_coverage_follows_the_report_days_then_the_read(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(monkeypatch, tmp_path, SCHEDULED)
    raw = tmp_path / "state/tiktok_ads/local/tiktok_ads.duckdb"

    # The first run reads 180 days from 2026-01-01, through June 29.
    _ = load_tiktok_ads(env, session=TikTok(report=daily("111")), now=NOW)
    assert coverage(raw) == {"tiktok_ads": datetime(2026, 6, 30, tzinfo=UTC)}

    # The next reaches today, so the data is as complete as that read.
    _ = load_tiktok_ads(env, session=TikTok(report=daily("111")), now=NOW)
    assert coverage(raw) == {"tiktok_ads": NOW}
