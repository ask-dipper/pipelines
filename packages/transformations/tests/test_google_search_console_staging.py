"""Google Search Console comes through staging renamed, typed and keyed:
countries in upper case, CTR and position as decimals."""

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

REPORTS = ("site_daily", "page_daily", "query_daily", "search_appearance_daily")
# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    *(f"+stg_google_search_console__{report}" for report in REPORTS),
    "+stg_google_search_console__sitemaps",
)
SITE = "'sc-domain:example.com' as site_url, date '2026-11-18' as date"
METRICS = """
    cast(3 as bigint) as clicks, cast(120 as bigint) as impressions,
    cast(0.025 as double) as ctr, cast(4.5 as double) as position
"""
RAW = f"""
create schema raw_google_search_console;
create table raw_google_search_console.site_daily as
select {SITE}, 'usa' as country, 'MOBILE' as device, {METRICS};
create table raw_google_search_console.page_daily as
select {SITE}, 'https://example.com/a' as page, 'usa' as country,
    'MOBILE' as device, {METRICS};
create table raw_google_search_console.query_daily as
select {SITE}, 'wool blanket' as query, 'https://example.com/a' as page,
    'usa' as country, 'MOBILE' as device, {METRICS};
create table raw_google_search_console.search_appearance_daily as
select {SITE}, 'PRODUCT_SNIPPETS' as search_appearance, {METRICS};
create table raw_google_search_console.sitemaps as
select 'sc-domain:example.com' as site_url,
    'https://example.com/sitemap.xml' as path, 'sitemap' as type,
    false as is_sitemaps_index, false as is_pending,
    timestamptz '2026-11-01 12:00:00+00' as last_submitted,
    timestamptz '2026-11-17 08:30:00+00' as last_downloaded,
    cast(0 as bigint) as warnings, cast(2 as bigint) as errors,
    cast('[{{"type": "web", "submitted": "120"}}]' as json) as contents;
"""
# Staging stores UTC instants without a zone.
SUBMITTED = datetime.fromisoformat("2026-11-01T12:00:00")
DOWNLOADED = datetime.fromisoformat("2026-11-17T08:30:00")
METRIC_VALUES = (3, 120, Decimal("0.025000000"), Decimal("4.500000000"))


def test_reports_and_sitemaps_are_renamed_and_typed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "google_search_console.duckdb"
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW)

    _ = build_sources(
        monkeypatch, raw, "google_search_console", namespace="search_console"
    )

    schema = "search_console_staging"
    assert rows(
        raw, f"select * from {schema}.stg_google_search_console__site_daily"
    ) == [
        ("sc-domain:example.com", "MOBILE", date(2026, 11, 18), *METRIC_VALUES, "USA")
    ]
    assert rows(
        raw, f"select * from {schema}.stg_google_search_console__query_daily"
    ) == [
        (
            "sc-domain:example.com",
            "wool blanket",
            "https://example.com/a",
            "MOBILE",
            date(2026, 11, 18),
            *METRIC_VALUES,
            "USA",
        )
    ]
    assert rows(
        raw,
        f"select * from {schema}.stg_google_search_console__search_appearance_daily",
    ) == [
        ("sc-domain:example.com", "PRODUCT_SNIPPETS", date(2026, 11, 18))
        + METRIC_VALUES
    ]
    assert rows(raw, f"select * from {schema}.stg_google_search_console__sitemaps") == [
        (
            "sc-domain:example.com",
            "https://example.com/sitemap.xml",
            "sitemap",
            False,
            False,
            SUBMITTED,
            DOWNLOADED,
            0,
            2,
        )
    ]
