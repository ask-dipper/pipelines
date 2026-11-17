"""Meta Ads comes through staging renamed and keyed. The loader already types
its values; staging names them, stores instants in UTC and keys each action
row back to its ad and day."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

ACTIONS = ("actions", "action_values", "costs_per_action")
# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_meta_ads__ad_accounts",
    "+stg_meta_ads__campaigns",
    "+stg_meta_ads__ad_sets",
    "+stg_meta_ads__ads",
    "+stg_meta_ads__ad_creatives",
    "+stg_meta_ads__ad_insights",
    *(f"+stg_meta_ads__ad_insight_{name}" for name in ACTIONS),
)
STATUS = "'ACTIVE' as status, 'ACTIVE' as effective_status"
BUDGETS = """
    cast(5000 as bigint) as daily_budget, cast(null as bigint) as lifetime_budget,
    cast(1200 as bigint) as budget_remaining
"""
CREATED = """
    timestamptz '2026-10-01 09:00:00-04' as created_time,
    timestamptz '2026-10-02 13:00:00+00' as updated_time
"""
NO_TIME = "cast(null as timestamptz)"
# Every action table has the same columns; the parent is the insights row.
ACTION = """
select action_type, cast(value as decimal(38, 9)) as value,
    cast(click_1d as decimal(38, 9)) as click_1d,
    cast(click_7d as decimal(38, 9)) as click_7d,
    cast(null as decimal(38, 9)) as view_1d,
    'row-1' as _dlt_root_id, 'row-1' as _dlt_parent_id,
    cast(0 as bigint) as _dlt_list_idx, 'action-' || action_type as _dlt_id
from (values {values}) as rows(action_type, value, click_1d, click_7d)
"""
RAW = f"""
create schema raw_meta_ads;
create table raw_meta_ads.ad_accounts as
select 'act_1234' as id, '1234' as account_id, 'Fixture account' as name,
    'USD' as currency, 'America/Los_Angeles' as timezone_name,
    cast(-8 as decimal(38, 9)) as timezone_offset_hours_utc,
    cast(1 as bigint) as account_status, cast(null as bigint) as disable_reason,
    timestamptz '2020-01-01 00:00:00+00' as created_time;

create table raw_meta_ads.campaigns as
select '1' as id, '1234' as account_id, 'Launch' as name,
    'OUTCOME_SALES' as objective, {STATUS}, 'AUCTION' as buying_type,
    cast(null as varchar) as bid_strategy, {BUDGETS},
    cast(null as bigint) as spend_cap,
    cast('[]' as json) as special_ad_categories,
    {NO_TIME} as start_time, {NO_TIME} as stop_time, {CREATED};

create table raw_meta_ads.ad_sets as
select '11' as id, '1234' as account_id, '1' as campaign_id,
    'Prospecting' as name, {STATUS}, 'OFFSITE_CONVERSIONS' as optimization_goal,
    'IMPRESSIONS' as billing_event, cast(null as varchar) as bid_strategy,
    cast(250 as bigint) as bid_amount, {BUDGETS}, 'WEBSITE' as destination_type,
    cast(null as json) as promoted_object, cast(null as json) as attribution_spec,
    cast('{{"geo_locations": {{"countries": ["US"]}}}}' as json) as targeting,
    timestamptz '2026-10-03 00:00:00-07' as start_time, {NO_TIME} as end_time,
    {CREATED};

create table raw_meta_ads.ads as
select '101' as id, '1234' as account_id, '1' as campaign_id, '11' as adset_id,
    'c1' as creative_id, 'Blanket video' as name, {STATUS},
    cast(null as json) as tracking_specs, {CREATED};

create table raw_meta_ads.ad_creatives as
select 'c1' as id, '1234' as account_id, 'Creative 1' as name,
    'ACTIVE' as status, 'VIDEO' as object_type, 'Stay warm' as title,
    'Wool blankets' as body, 'SHOP_NOW' as call_to_action_type,
    'https://example.com/blankets' as link_url, 'utm_source=meta' as url_tags,
    '9_1' as effective_object_story_id,
    cast('{{"page_id": "9"}}' as json) as object_story_spec,
    cast(null as json) as asset_feed_spec;

create table raw_meta_ads.ad_insights as
select '101' as ad_id, date '2026-10-30' as date_start,
    date '2026-10-30' as date_stop, '1234' as account_id, '1' as campaign_id,
    '11' as adset_id, 'USD' as account_currency,
    cast(12.34 as decimal(38, 9)) as spend, cast(1000 as bigint) as impressions,
    cast(800 as bigint) as reach, cast(1.25 as decimal(38, 9)) as frequency,
    cast(25 as bigint) as clicks, cast(20 as bigint) as unique_clicks,
    cast(18 as bigint) as inline_link_clicks, cast(2.5 as decimal(38, 9)) as ctr,
    cast(0.4936 as decimal(38, 9)) as cpc, cast(12.34 as decimal(38, 9)) as cpm,
    cast(null as decimal(38, 9)) as cpp, 'row-1' as _dlt_id;

create table raw_meta_ads.ad_insights__actions as
{ACTION.format(values="('link_click', 20, 20, null), ('purchase', 2, 1, 2)")};
create table raw_meta_ads.ad_insights__action_values as
{ACTION.format(values="('purchase', 150.5, null, 150.5)")};
create table raw_meta_ads.ad_insights__cost_per_action_type as
{ACTION.format(values="('purchase', 6.17, null, null)")};
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = build_sources(monkeypatch, raw, "meta_ads", namespace="meta")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def test_objects_are_renamed_and_instants_are_utc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select ad_account_id, account_id, currency_code, time_zone, "
        "account_status_code from meta_staging.stg_meta_ads__ad_accounts",
    ) == [("act_1234", "1234", "USD", "America/Los_Angeles", 1)]
    # Budgets stay in the currency's minor units: 5000 is 50 US dollars.
    assert rows(
        raw,
        "select campaign_id, campaign_name, daily_budget_minor_units, "
        "lifetime_budget_minor_units, cast(created_at as varchar), "
        "typeof(created_at), start_at from meta_staging.stg_meta_ads__campaigns",
    ) == [("1", "Launch", 5000, None, "2026-10-01 13:00:00", "TIMESTAMP", None)]
    assert rows(
        raw,
        "select ad_set_id, campaign_id, bid_minor_units, "
        "targeting ->> '$.geo_locations.countries[0]', cast(start_at as varchar) "
        "from meta_staging.stg_meta_ads__ad_sets",
    ) == [("11", "1", 250, "US", "2026-10-03 07:00:00")]
    assert rows(
        raw,
        "select ad_id, ad_set_id, ad_creative_id, ad_name, effective_status "
        "from meta_staging.stg_meta_ads__ads",
    ) == [("101", "11", "c1", "Blanket video", "ACTIVE")]
    assert rows(
        raw,
        "select ad_creative_id, title, link_url, object_story_spec ->> 'page_id' "
        "from meta_staging.stg_meta_ads__ad_creatives",
    ) == [("c1", "Stay warm", "https://example.com/blankets", "9")]


def test_insights_and_their_actions_are_keyed_by_ad_and_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    day = date(2026, 10, 30)
    assert rows(
        raw,
        "select ad_id, report_date, ad_set_id, account_currency, spend_amount, "
        "impressions, reach, clicks, ctr, cpc_amount, cpp_amount "
        "from meta_staging.stg_meta_ads__ad_insights",
    ) == [
        ("101", day, "11", "USD", Decimal("12.34"), 1000, 800, 25)
        + (Decimal("2.5"), Decimal("0.4936"), None)
    ]
    # Every attribution window passes through; staging chooses none.
    assert rows(
        raw,
        "select ad_id, report_date, action_type, action_value, click_1d_value, "
        "click_7d_value, view_1d_value "
        "from meta_staging.stg_meta_ads__ad_insight_actions order by action_type",
    ) == [
        ("101", day, "link_click", Decimal(20), Decimal(20), None, None),
        ("101", day, "purchase", Decimal(2), Decimal(1), Decimal(2), None),
    ]
    assert rows(
        raw,
        "select ad_id, report_date, action_type, action_value, click_7d_value "
        "from meta_staging.stg_meta_ads__ad_insight_action_values",
    ) == [("101", day, "purchase", Decimal("150.5"), Decimal("150.5"))]
    assert rows(
        raw,
        "select ad_id, report_date, action_type, action_value "
        "from meta_staging.stg_meta_ads__ad_insight_costs_per_action",
    ) == [("101", day, "purchase", Decimal("6.17"))]


def test_an_action_type_listed_twice_for_an_ad_and_day_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    write_raw(
        raw,
        "insert into raw_meta_ads.ad_insights__actions "
        "select * from raw_meta_ads.ad_insights__actions "
        "where action_type = 'purchase';",
    )

    with pytest.raises(RuntimeError, match="meta_ads_ad_insight_actions_unique_key"):
        build(raw, monkeypatch)
