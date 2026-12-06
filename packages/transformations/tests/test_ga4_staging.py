"""GA4 comes through staging keyed by the property's report day. The loader
types every value already; staging names amounts, keeps the evidence's read
time as a UTC instant, and warns when the property's zone is not the
reporting zone."""

import re
from datetime import date
from pathlib import Path

import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence, text
from tests.model_build import Staging, rows, utc

REPORTS = (
    "traffic_acquisition",
    "landing_pages",
    "ecommerce_items",
    "events",
    "devices_geo",
)
TABLES = (*REPORTS, "report_evidence")
# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(*(f"+stg_ga4__{table}" for table in TABLES))
DAY = "date '2026-11-18' as date"
SESSIONS = """
    cast(10 as bigint) as sessions, cast(7 as bigint) as engaged_sessions,
    cast(8 as bigint) as total_users, cast(3 as bigint) as new_users
"""
PURCHASES = """
    cast(1.5 as decimal(38, 9)) as key_events,
    cast(2 as bigint) as ecommerce_purchases,
    cast(170.25 as decimal(38, 9)) as purchase_revenue
"""
RAW = f"""
create schema raw_ga4;
create table raw_ga4.traffic_acquisition as
select {DAY}, 'google' as session_source, 'cpc' as session_medium,
    'Holiday' as session_campaign_name,
    'Paid Search' as session_default_channel_group, {SESSIONS},
    cast(25 as bigint) as screen_page_views, {PURCHASES},
    cast(310.5 as decimal(38, 9)) as user_engagement_seconds;
create table raw_ga4.landing_pages as
select {DAY}, '/products/wool-throw' as landing_page, {SESSIONS}, {PURCHASES};
create table raw_ga4.ecommerce_items as
select {DAY}, 'SKU-1' as item_id, 'Wool throw' as item_name,
    'Fixture' as item_brand, 'Blankets' as item_category,
    cast(40 as bigint) as items_viewed, cast(6 as bigint) as items_added_to_cart,
    cast(2 as bigint) as items_purchased,
    cast(170.25 as decimal(38, 9)) as item_revenue;
create table raw_ga4.events as
select {DAY}, 'purchase' as event_name, cast(2 as bigint) as event_count,
    cast(2 as bigint) as total_users,
    cast(170.25 as decimal(38, 9)) as event_value;
create table raw_ga4.devices_geo as
select {DAY}, 'mobile' as device_category, 'United States' as country,
    {SESSIONS}, {PURCHASES};
create table raw_ga4.report_evidence as
select report, {DAY}, '123456789' as property_id, cast(1 as bigint) as row_count,
    false as subject_to_thresholding, false as data_loss_from_other_row,
    false as sampled, cast(null as varchar) as truncation_reasons,
    'America/New_York' as time_zone, 'USD' as currency_code,
    timestamptz '2026-11-19 06:30:00+00' as observed_at
from (values {", ".join(f"('{report}')" for report in REPORTS)}) as reports(report);
"""
STAGING = Staging(("ga4",), namespace="ga4", raw=RAW)


def zone_check(built: Path) -> list[str]:
    """The status of each reporting-zone test in the build: only the GA4
    evidence model has one."""
    results = sequence(mapping(read_json(built / "run_results.json"))["results"])
    return [
        text(result["status"])
        for result in map(mapping, results)
        if text(result["unique_id"]).startswith(
            "test.analytics_toolkit.matches_reporting_time_zone"
        )
    ]


def test_every_report_and_its_evidence_stage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "ga4.duckdb"
    built = STAGING.build(monkeypatch, raw)

    assert {
        table: rows(raw, f"select count(*) from ga4_staging.stg_ga4__{table}")
        for table in TABLES
    } == {table: [(1,)] for table in REPORTS} | {"report_evidence": [(5,)]}
    # The read time is the UTC instant, though tests run in New York.
    assert rows(
        raw,
        "select report, report_date, observed_at, truncation_reasons "
        "from ga4_staging.stg_ga4__report_evidence order by report",
    ) == [
        (report, date(2026, 11, 18), utc(2026, 11, 19, 6, 30), None)
        for report in sorted(REPORTS)
    ]
    assert zone_check(built) == ["pass"]


def test_a_property_in_another_zone_than_the_reporting_zone_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The client reports in New York. A Los Angeles property's days start
    # three hours later, so a join on date with order dates misattributes.
    built = STAGING.build(
        monkeypatch,
        tmp_path / "ga4.duckdb",
        "update raw_ga4.report_evidence set time_zone = 'America/Los_Angeles';",
    )

    assert zone_check(built) == ["warn"]


def test_a_row_read_twice_fails_its_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    twice = "".join(
        f"insert into raw_ga4.{table} select * from raw_ga4.{table};"
        for table in TABLES
    )

    with pytest.raises(RuntimeError) as failure:
        _ = STAGING.build(monkeypatch, tmp_path / "ga4.duckdb", twice)

    # dbt reports each failed test as FAIL, the failing row count, its name.
    output = str(failure.value)
    assert [
        table
        for table in TABLES
        if not re.search(rf"FAIL \d+ ga4_{table}_unique_key ", output)
    ] == []
