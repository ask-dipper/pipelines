"""Meta Ads comes through staging renamed and keyed. The loader already types
its values; staging names them, stores instants in UTC and keys each action
row back to its ad and day."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from tests.model_build import Staging, rows

ACTIONS = ("actions", "action_values", "costs_per_action")
SPLITS = {
    "age_gender": "'25-34' as age, 'female' as gender",
    "placement": "'instagram' as publisher_platform, "
    "'instagram_reels' as platform_position",
    "device": "'mobile_app' as device_platform",
}
# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_meta_ads_objects__ad_accounts",
    "+stg_meta_ads_objects__campaigns",
    "+stg_meta_ads_objects__ad_sets",
    "+stg_meta_ads_objects__ads",
    "+stg_meta_ads_objects__ad_creatives",
    "+stg_meta_ads_objects__ad_images",
    "+stg_meta_ads_objects__ad_videos",
    "+stg_meta_ads_insights__ad_insights",
    *(f"+stg_meta_ads_insights__ad_insight_{name}" for name in ACTIONS),
    "+stg_meta_ads_hourly__ad_insights_by_hour",
    *(f"+stg_meta_ads_breakdowns__ad_insights_by_{split}" for split in SPLITS),
    *(f"+stg_meta_ads_breakdowns__ad_insight_actions_by_{split}" for split in SPLITS),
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
# When the id listings began: after the fixture objects last changed.
LISTED_AT = "timestamptz '2026-10-03 00:00:00+00' as listed_at"
KEYS = """
'101' as ad_id, date '2026-10-30' as date_start, date '2026-10-30' as date_stop,
    '1234' as account_id, '1' as campaign_id, '11' as adset_id,
    'USD' as account_currency
"""
DELIVERY = """
cast(12.34 as decimal(38, 9)) as spend, cast(1000 as bigint) as impressions,
    cast(25 as bigint) as clicks, cast(18 as bigint) as inline_link_clicks
"""
VIDEO = """
cast(300 as bigint) as video_play_actions,
    cast(90 as bigint) as video_thruplay_watched_actions,
    cast(200 as bigint) as video_p25_watched_actions,
    cast(150 as bigint) as video_p50_watched_actions,
    cast(100 as bigint) as video_p75_watched_actions,
    cast(80 as bigint) as video_p95_watched_actions,
    cast(70 as bigint) as video_p100_watched_actions,
    cast(null as bigint) as video_30_sec_watched_actions,
    cast(6.5 as decimal(38, 9)) as video_avg_time_watched_actions
"""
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
create schema raw_meta_ads_objects;
create schema raw_meta_ads_insights;
create schema raw_meta_ads_breakdowns;
create schema raw_meta_ads_hourly;

create table raw_meta_ads_objects.ad_accounts as
select 'act_1234' as id, '1234' as account_id, 'Fixture account' as name,
    'USD' as currency, 'America/Los_Angeles' as timezone_name,
    cast(-8 as decimal(38, 9)) as timezone_offset_hours_utc,
    cast(1 as bigint) as account_status, cast(null as bigint) as disable_reason,
    timestamptz '2020-01-01 00:00:00+00' as created_time;

create table raw_meta_ads_objects.campaigns as
select '1' as id, '1234' as account_id, 'Launch' as name,
    'OUTCOME_SALES' as objective, {STATUS}, 'AUCTION' as buying_type,
    cast(null as varchar) as bid_strategy, {BUDGETS},
    cast(null as bigint) as spend_cap,
    cast('[]' as json) as special_ad_categories,
    {NO_TIME} as start_time, {NO_TIME} as stop_time, {CREATED};

create table raw_meta_ads_objects.ad_sets as
select '11' as id, '1234' as account_id, '1' as campaign_id,
    'Prospecting' as name, {STATUS}, 'OFFSITE_CONVERSIONS' as optimization_goal,
    'IMPRESSIONS' as billing_event, cast(null as varchar) as bid_strategy,
    cast(250 as bigint) as bid_amount, {BUDGETS}, 'WEBSITE' as destination_type,
    cast(null as json) as promoted_object, cast(null as json) as attribution_spec,
    cast('{{"geo_locations": {{"countries": ["US"]}}}}' as json) as targeting,
    timestamptz '2026-10-03 00:00:00-07' as start_time, {NO_TIME} as end_time,
    {CREATED};

create table raw_meta_ads_objects.ads as
select '101' as id, '1234' as account_id, '1' as campaign_id, '11' as adset_id,
    'c1' as creative_id, 'Blanket video' as name, {STATUS},
    cast(null as json) as tracking_specs, {CREATED};

create table raw_meta_ads_objects.campaign_ids as
select '1' as id, {LISTED_AT};
create table raw_meta_ads_objects.ad_set_ids as
select '11' as id, {LISTED_AT};
create table raw_meta_ads_objects.ad_ids as
select '101' as id, {LISTED_AT};
create table raw_meta_ads_objects.listings as
select * from (values ('campaign_ids'), ('ad_set_ids'), ('ad_ids')) as t(listed_table),
    (select {LISTED_AT});

create table raw_meta_ads_objects.ad_creatives as
select 'c1' as id, '1234' as account_id, 'Creative 1' as name,
    'ACTIVE' as status, 'VIDEO' as object_type, 'Stay warm' as title,
    'Wool blankets' as body, 'SHOP_NOW' as call_to_action_type,
    'https://example.com/blankets' as link_url, 'utm_source=meta' as url_tags,
    '9_1' as effective_object_story_id,
    cast('{{"page_id": "9"}}' as json) as object_story_spec,
    cast(null as json) as asset_feed_spec, 'abc' as image_hash,
    'https://example.com/i.jpg' as image_url, 'v1' as video_id,
    cast(null as varchar) as thumbnail_url;

create table raw_meta_ads_objects.ad_images as
select '1234:abc' as id, 'abc' as hash, '1234' as account_id,
    'blanket.jpg' as name, 'ACTIVE' as status, cast(1080 as bigint) as width,
    cast(1080 as bigint) as height, cast(2160 as bigint) as original_width,
    cast(2160 as bigint) as original_height,
    'https://example.com/p.jpg' as permalink_url,
    'https://example.com/i.jpg' as url, {CREATED};

create table raw_meta_ads_objects.ad_videos as
select 'v1' as id, 'Blanket reel' as title, cast(null as varchar) as description,
    cast(15.2 as decimal(38, 9)) as length,
    '/fixture/videos/v1' as permalink_url,
    'https://example.com/t.jpg' as picture, {CREATED};

create table raw_meta_ads_insights.ad_insights as
select '101' as ad_id, date '2026-10-30' as date_start,
    date '2026-10-30' as date_stop, '1234' as account_id, '1' as campaign_id,
    '11' as adset_id, 'USD' as account_currency,
    cast(12.34 as decimal(38, 9)) as spend, cast(1000 as bigint) as impressions,
    cast(800 as bigint) as reach, cast(1.25 as decimal(38, 9)) as frequency,
    cast(25 as bigint) as clicks, cast(20 as bigint) as unique_clicks,
    cast(18 as bigint) as inline_link_clicks, cast(2.5 as decimal(38, 9)) as ctr,
    cast(0.4936 as decimal(38, 9)) as cpc, cast(12.34 as decimal(38, 9)) as cpm,
    cast(null as decimal(38, 9)) as cpp, {VIDEO}, 'row-1' as _dlt_id;

create table raw_meta_ads_hourly.ad_insights_hourly as
select {KEYS}, '13:00:00 - 13:59:59'
    as hourly_stats_aggregated_by_advertiser_time_zone, {DELIVERY};

create table raw_meta_ads_insights.ad_insights__actions as
{ACTION.format(values="('link_click', 20, 20, null), ('purchase', 2, 1, 2)")};
create table raw_meta_ads_insights.ad_insights__action_values as
{ACTION.format(values="('purchase', 150.5, null, 150.5)")};
create table raw_meta_ads_insights.ad_insights__cost_per_action_type as
{ACTION.format(values="('purchase', 6.17, null, null)")};
""" + "".join(
    f"""
create table raw_meta_ads_breakdowns.ad_insights_{split} as
select {KEYS}, {values}, {DELIVERY}, {VIDEO}, 'row-1' as _dlt_id;
create table raw_meta_ads_breakdowns.ad_insights_{split}__actions as
{ACTION.format(values="('link_click', 20, 20, null), ('purchase', 2, 1, 2)")};
create table raw_meta_ads_breakdowns.ad_insights_{split}__action_values as
{ACTION.format(values="('purchase', 150.5, null, 150.5)")};
"""
    for split, values in SPLITS.items()
)


STAGING = Staging(
    (
        "meta_ads_objects",
        "meta_ads_insights",
        "meta_ads_breakdowns",
        "meta_ads_hourly",
    ),
    namespace="meta",
    raw=RAW,
)


def test_objects_are_renamed_and_instants_are_utc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    assert rows(
        raw,
        "select ad_account_id, account_id, currency_code, time_zone, "
        "account_status_code from meta_staging.stg_meta_ads_objects__ad_accounts",
    ) == [("act_1234", "1234", "USD", "America/Los_Angeles", 1)]
    # Budgets stay in the currency's minor units: 5000 is 50 US dollars.
    assert rows(
        raw,
        "select campaign_id, campaign_name, daily_budget_minor_units, "
        "lifetime_budget_minor_units, cast(created_at as varchar), "
        "typeof(created_at), start_at "
        "from meta_staging.stg_meta_ads_objects__campaigns",
    ) == [("1", "Launch", 5000, None, "2026-10-01 13:00:00", "TIMESTAMP", None)]
    assert rows(
        raw,
        "select ad_set_id, campaign_id, bid_minor_units, "
        "targeting ->> '$.geo_locations.countries[0]', cast(start_at as varchar) "
        "from meta_staging.stg_meta_ads_objects__ad_sets",
    ) == [("11", "1", 250, "US", "2026-10-03 07:00:00")]
    assert rows(
        raw,
        "select ad_id, ad_set_id, ad_creative_id, ad_name, effective_status "
        "from meta_staging.stg_meta_ads_objects__ads",
    ) == [("101", "11", "c1", "Blanket video", "ACTIVE")]
    assert rows(
        raw,
        "select ad_creative_id, title, link_url, object_story_spec ->> 'page_id' "
        "from meta_staging.stg_meta_ads_objects__ad_creatives",
    ) == [("c1", "Stay warm", "https://example.com/blankets", "9")]


def test_an_object_meta_no_longer_lists_is_marked_deleted_and_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    # Campaign 2 changed before the listing and is not in it: deleted.
    # Campaign 3 was created after the listing began: not yet listed.
    _ = STAGING.build(
        monkeypatch,
        raw,
        """
insert into raw_meta_ads_objects.campaigns
    (id, name, status, effective_status, updated_time)
values
    ('2', 'Gone', 'PAUSED', 'PAUSED', timestamptz '2026-10-02 00:00:00+00'),
    ('3', 'New', 'ACTIVE', 'ACTIVE', timestamptz '2026-10-04 00:00:00+00');
delete from raw_meta_ads_objects.listings where listed_table = 'ad_ids';
""",
    )

    assert rows(
        raw,
        "select campaign_id, status, effective_status "
        "from meta_staging.stg_meta_ads_objects__campaigns order by campaign_id",
    ) == [
        ("1", "ACTIVE", "ACTIVE"),
        ("2", "DELETED", "DELETED"),
        ("3", "ACTIVE", "ACTIVE"),
    ]
    # With no listing read yet, nothing is marked deleted.
    assert rows(
        raw, "select ad_id, status from meta_staging.stg_meta_ads_objects__ads"
    ) == [("101", "ACTIVE")]


def test_a_listing_that_finds_nothing_marks_every_earlier_object_deleted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    # Every ad set is gone: the latest listing ran and found none.
    _ = STAGING.build(monkeypatch, raw, "delete from raw_meta_ads_objects.ad_set_ids;")

    assert rows(
        raw,
        "select ad_set_id, status, effective_status "
        "from meta_staging.stg_meta_ads_objects__ad_sets",
    ) == [("11", "DELETED", "DELETED")]
    assert rows(
        raw,
        "select campaign_id, status from meta_staging.stg_meta_ads_objects__campaigns",
    ) == [("1", "ACTIVE")]


def test_insights_and_their_actions_are_keyed_by_ad_and_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    day = date(2026, 10, 30)
    assert rows(
        raw,
        "select ad_id, report_date, ad_set_id, account_currency, spend_amount, "
        "impressions, reach, clicks, ctr, cpc_amount, cpp_amount "
        "from meta_staging.stg_meta_ads_insights__ad_insights",
    ) == [
        ("101", day, "11", "USD", Decimal("12.34"), 1000, 800, 25)
        + (Decimal("2.5"), Decimal("0.4936"), None)
    ]
    # Every attribution window passes through; staging chooses none.
    assert rows(
        raw,
        "select ad_id, report_date, action_type, action_value, click_1d_value, "
        "click_7d_value, view_1d_value "
        "from meta_staging.stg_meta_ads_insights__ad_insight_actions "
        "order by action_type",
    ) == [
        ("101", day, "link_click", Decimal(20), Decimal(20), None, None),
        ("101", day, "purchase", Decimal(2), Decimal(1), Decimal(2), None),
    ]
    assert rows(
        raw,
        "select ad_id, report_date, action_type, action_value, click_7d_value "
        "from meta_staging.stg_meta_ads_insights__ad_insight_action_values",
    ) == [("101", day, "purchase", Decimal("150.5"), Decimal("150.5"))]
    assert rows(
        raw,
        "select ad_id, report_date, action_type, action_value "
        "from meta_staging.stg_meta_ads_insights__ad_insight_costs_per_action",
    ) == [("101", day, "purchase", Decimal("6.17"))]


def test_breakdowns_hours_and_video_metrics_are_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    day = date(2026, 10, 30)
    assert rows(
        raw,
        "select video_plays, video_thruplays, video_p100_watched, "
        "video_30s_watched, video_avg_watch_seconds "
        "from meta_staging.stg_meta_ads_insights__ad_insights",
    ) == [(300, 90, 70, None, Decimal("6.5"))]
    assert rows(
        raw,
        "select ad_id, report_date, age, gender, spend_amount, video_p25_watched "
        "from meta_staging.stg_meta_ads_breakdowns__ad_insights_by_age_gender",
    ) == [("101", day, "25-34", "female", Decimal("12.34"), 200)]
    # Counts and values of one action type meet on one row.
    assert rows(
        raw,
        "select publisher_platform, platform_position, action_type, "
        "action_quantity, action_value_amount "
        "from meta_staging.stg_meta_ads_breakdowns__ad_insight_actions_by_placement "
        "order by action_type",
    ) == [
        ("instagram", "instagram_reels", "link_click", Decimal(20), None),
        ("instagram", "instagram_reels", "purchase", Decimal(2), Decimal("150.5")),
    ]
    assert rows(
        raw,
        "select device_platform, count(*) "
        "from meta_staging.stg_meta_ads_breakdowns__ad_insight_actions_by_device "
        "group by 1",
    ) == [("mobile_app", 2)]
    assert rows(
        raw,
        "select ad_id, report_date, report_hour, impressions "
        "from meta_staging.stg_meta_ads_hourly__ad_insights_by_hour",
    ) == [("101", day, 13, 1000)]


def test_creatives_join_to_the_image_and_video_library(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "meta.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    assert rows(
        raw,
        "select c.ad_creative_id, i.image_name, i.width, v.video_title, "
        "v.length_seconds, cast(v.created_at as varchar) "
        "from meta_staging.stg_meta_ads_objects__ad_creatives c "
        "join meta_staging.stg_meta_ads_objects__ad_images i using (image_hash) "
        "join meta_staging.stg_meta_ads_objects__ad_videos v using (video_id)",
    ) == [
        ("c1", "blanket.jpg", 1080, "Blanket reel", Decimal("15.2"))
        + ("2026-10-01 13:00:00",)
    ]
