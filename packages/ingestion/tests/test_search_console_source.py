"""Google Search Console reads the Pacific days of one window and replaces
each day it reads."""

from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import pytest
from google.oauth2.credentials import Credentials

from analytics_ingestion.google_search_console import source as gsc
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import WindowedSource, load
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.search_console_fakes import SITE_URL, TOKEN, FakeSearchConsole
from tests.source_environment import write_settings

# One Pacific day: 2026-07-22 00:00 to 24:00 in Los Angeles.
START = datetime(2026, 7, 22, 7, tzinfo=UTC)
END = datetime(2026, 7, 23, 7, tzinfo=UTC)
DATABASE = "state/google_search_console/local/google_search_console.duckdb"
DATASET = "raw_google_search_console"


def windowed() -> WindowedSource:
    return WindowedSource(
        "google_search_console",
        lambda env: gsc.pipeline(env, SITE_URL),
        lambda env, start, end: gsc.read(env, SITE_URL, start, end),
        START.date(),
        asset="google_search_console_raw",
        job=Load("google_search_console_load", DATASET),
        description="Search Console performance.",
        schedule=None,
    )


@pytest.fixture(autouse=True)
def token(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unexpiring access token, so no test reaches Google's token endpoint."""

    def credentials(_: object) -> Credentials:
        return Credentials(token=TOKEN)

    monkeypatch.setattr(gsc, "credentials", credentials)


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_window_reads_every_report_page_for_its_pacific_days(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(gsc, "PAGE_SIZE", 2)
    api = FakeSearchConsole(rows_per_day=3).install(throttled_adapter)

    report = load(windowed(), write_settings(tmp_path), START, END)

    assert report["site_daily_rows"] == report["query_daily_rows"] == 3
    assert report["page_daily_rows"] == report["search_appearance_daily_rows"] == 3
    assert report["sites_rows"] == report["sitemaps_rows"] == 1
    [site, *pages] = api.bodies(["date", "country", "device"])
    assert (site["startDate"], site["endDate"]) == ("2026-07-22", "2026-07-22")
    assert (site["aggregationType"], site["dataState"]) == ("byProperty", "all")
    # Two rows a page: 3 rows take a second page and an empty third.
    assert [body["startRow"] for body in [site, *pages]] == [0, 2, 4]
    assert api.bodies(["date", "page", "country", "device"])[0]["aggregationType"] == (
        "byPage"
    )
    assert api.bodies(["date", "query", "page", "country", "device"])
    assert api.tokens == {f"Bearer {TOKEN}"}
    assert rows(
        tmp_path,
        "select site_url, date, query, page, country, device, clicks, impressions, "
        f"position from {DATASET}.query_daily order by query limit 1",
    ) == [
        (
            SITE_URL,
            date(2026, 7, 22),
            "query-0",
            "page-0",
            "country-0",
            "device-0",
            0,
            10,
            1.5,
        )
    ]
    assert rows(
        tmp_path, f"select site_url, permission_level from {DATASET}.sites"
    ) == [(SITE_URL, "siteRestrictedUser")]
    assert rows(
        tmp_path,
        f"select site_url, path, errors, last_submitted from {DATASET}.sitemaps",
    ) == [
        (
            SITE_URL,
            "https://example.com/sitemap.xml",
            2,
            datetime(2026, 7, 1, 12, tzinfo=UTC),
        )
    ]


def test_search_appearance_is_read_one_day_at_a_time_without_other_dimensions(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeSearchConsole(rows_per_day=2).install(throttled_adapter)

    _ = load(
        windowed(),
        write_settings(tmp_path),
        START,
        datetime(2026, 7, 25, 7, tzinfo=UTC),
    )

    days = [
        (body["startDate"], body["endDate"])
        for body in api.bodies(["searchAppearance"])
        if body["startRow"] == 0
    ]
    assert days == [(day, day) for day in ("2026-07-22", "2026-07-23", "2026-07-24")]
    assert rows(
        tmp_path,
        "select date, count(*) from "
        f"{DATASET}.search_appearance_daily group by date order by date",
    ) == [
        (date(2026, 7, 22), 2),
        (date(2026, 7, 23), 2),
        (date(2026, 7, 24), 2),
    ]


def test_a_day_read_again_keeps_only_its_latest_rows(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeSearchConsole(rows_per_day=3).install(throttled_adapter)
    env = write_settings(tmp_path)
    _ = load(windowed(), env, START, END)

    api.rows_per_day = 1
    api.sitemaps = []
    _ = load(windowed(), env, START, END)

    for table in (*gsc.WINDOWED,):
        assert rows(tmp_path, f"select count(*) from {DATASET}.{table}") == [(1,)]


def test_a_window_is_read_as_the_pacific_days_it_touches() -> None:
    assert gsc.pacific_days(START, END) == (date(2026, 7, 22), date(2026, 7, 22))
    # A UTC day spans two Pacific days.
    assert gsc.pacific_days(
        datetime(2026, 7, 22, tzinfo=UTC), datetime(2026, 7, 23, tzinfo=UTC)
    ) == (date(2026, 7, 21), date(2026, 7, 22))


def test_a_window_with_no_data_loads_no_performance_rows(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeSearchConsole(rows_per_day=0).install(throttled_adapter)

    report = load(windowed(), write_settings(tmp_path), START, END)

    assert not any(report.get(f"{table}_rows") for table in gsc.WINDOWED)
