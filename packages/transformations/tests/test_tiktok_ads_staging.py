"""TikTok Ads comes through staging renamed, typed and keyed. The loader keeps
every value as TikTok's text; staging gives each its real type."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_tiktok_ads__campaigns",
    "+stg_tiktok_ads__ad_groups",
    "+stg_tiktok_ads__ads",
    "+stg_tiktok_ads__ad_daily_report",
    "+stg_tiktok_ads__ad_hourly_report",
    "+stg_tiktok_ads__ad_age_gender_daily_report",
    "+stg_tiktok_ads__ad_platform_daily_report",
    "+stg_tiktok_ads__ad_placement_daily_report",
    "+stg_tiktok_ads__ad_images",
    "+stg_tiktok_ads__videos",
    "+stg_tiktok_ads__images",
    "+stg_tiktok_ads__identities",
    "+stg_tiktok_ads__spark_ad_posts",
)
STATUS = "'ENABLE' as operation_status, 'CAMPAIGN_STATUS_ENABLE' as secondary_status"
TIMES = "'2026-01-05 08:30:00' as create_time, '2026-02-01 00:00:00' as modify_time"
VIDEO = (
    "'40' as video_play_actions, '20' as video_watched_2s, "
    "'10' as video_watched_6s, '9' as video_views_p25, '8' as video_views_p50, "
    "'6' as video_views_p75, '5' as video_views_p100, "
    "'4.25' as average_video_play"
)
AUDIENCE = (
    "'0.75' as spend, '50' as impressions, '1' as clicks, '45' as reach, "
    f"'0' as conversion, {VIDEO}"
)
RAW = f"""
create schema raw_tiktok_ads;
create table raw_tiktok_ads.campaigns as
select '1' as campaign_id, '7001' as advertiser_id, 'Launch' as campaign_name,
    'WEB_CONVERSIONS' as objective_type, 'BUDGET_MODE_DAY' as budget_mode,
    '50.0' as budget, {STATUS}, {TIMES};

create table raw_tiktok_ads.ad_groups as
select '11' as adgroup_id, '1' as campaign_id, '7001' as advertiser_id,
    'Prospecting' as adgroup_name, 'PLACEMENT_TYPE_AUTOMATIC' as placement_type,
    'CONVERT' as optimization_goal, 'OCPM' as billing_event,
    'BID_TYPE_CUSTOM' as bid_type, '12.5' as bid_price,
    'BUDGET_MODE_DAY' as budget_mode, '20' as budget,
    'SCHEDULE_FROM_NOW' as schedule_type,
    '2026-01-06 00:00:00' as schedule_start_time,
    cast(null as varchar) as schedule_end_time, {STATUS}, {TIMES};

create table raw_tiktok_ads.ads as
select '111' as ad_id, '11' as adgroup_id, '1' as campaign_id,
    '7001' as advertiser_id, 'Blanket video' as ad_name,
    'SINGLE_VIDEO' as ad_format, 'Stay warm' as ad_text,
    'SHOP_NOW' as call_to_action, 'https://example.com/blankets' as landing_page_url,
    'v1' as video_id, 'i1' as identity_id, 'AUTH_CODE' as identity_type,
    cast(null as varchar) as identity_authorized_bc_id,
    '7300' as tiktok_item_id, {STATUS}, {TIMES},
    'ad-row' as _dlt_id;

create table raw_tiktok_ads.ads__image_ids as
select image_id as value, position as _dlt_list_idx,
    'ad-row' as _dlt_parent_id
from (values ('img1', 0), ('img2', 1)) as images(image_id, position);

create table raw_tiktok_ads.videos as
select 'v1' as video_id, 'm1' as material_id, 'cozy.mp4' as file_name,
    'mp4' as format, '15.2' as duration, '720' as width, '1280' as height,
    '2000000' as bit_rate, '3800000' as size, 'abc' as signature,
    'https://example.com/cover' as video_cover_url,
    'https://example.com/preview' as preview_url, 'True' as displayable,
    '2026-01-05T08:30:00Z' as create_time, '2026-02-01T00:00:00Z' as modify_time;

create table raw_tiktok_ads.images as
select 'img1' as image_id, 'm2' as material_id, 'cozy.jpg' as file_name,
    'jpeg' as format, '720' as width, '720' as height, '120000' as size,
    'def' as signature, 'https://example.com/image' as image_url,
    'False' as displayable, '2026-01-05 08:30:00' as create_time,
    '2026-02-01 00:00:00' as modify_time;

create table raw_tiktok_ads.identities as
select 'i1' as identity_id, 'AUTH_CODE' as identity_type,
    cast(null as varchar) as identity_authorized_bc_id,
    'Fixture' as display_name, 'https://example.com/avatar' as profile_image,
    'AVAILABLE' as available_status;

create table raw_tiktok_ads.spark_ad_posts as
select '7300' as item_id, 'Cozy season' as post_text, 'STATUS_ENABLE' as post_status,
    'i1' as identity_id, 'fixture' as tiktok_name, 'AUTHORIZED' as ad_auth_status,
    '2026-01-01 00:00:00' as auth_start_time,
    '2026-12-31 00:00:00' as auth_end_time,
    '2025-12-30 00:00:00' as invite_start_time, '9.5' as duration,
    '1080' as width, '1920' as height,
    'https://example.com/poster' as poster_url,
    'https://example.com/preview' as preview_url;

create table raw_tiktok_ads.ad_daily_report as
select '7001' as advertiser_id, '111' as ad_id, day as stat_time_day,
    spend, '100' as impressions, '3' as clicks, '90' as reach,
    '2' as conversion, '1' as complete_payment, {VIDEO},
    '6.1' as average_video_play_per_user, '4' as likes, '0' as comments,
    cast(null as varchar) as shares, '1' as follows, '3' as profile_visits
from (
    values ('2026-11-18 00:00:00', '1.50'), ('2026-11-19 00:00:00', '0')
) as rows(day, spend);

create table raw_tiktok_ads.ad_hourly_report as
select '7001' as advertiser_id, '111' as ad_id, hour as stat_time_hour,
    {AUDIENCE}, '1' as complete_payment
from (
    values ('2026-11-18 09:00:00'), ('2026-11-18 23:00:00')
) as hours(hour);

create table raw_tiktok_ads.ad_age_gender_daily_report as
select '7001' as advertiser_id, '111' as ad_id,
    '2026-11-18 00:00:00' as stat_time_day, age, 'FEMALE' as gender, {AUDIENCE}
from (values ('AGE_18_24'), ('AGE_25_34')) as ages(age);

create table raw_tiktok_ads.ad_platform_daily_report as
select '7001' as advertiser_id, '111' as ad_id,
    '2026-11-18 00:00:00' as stat_time_day, 'IOS' as platform, {AUDIENCE};

create table raw_tiktok_ads.ad_placement_daily_report as
select '7001' as advertiser_id, '111' as ad_id,
    '2026-11-18 00:00:00' as stat_time_day, 'PLACEMENT_TIKTOK' as placement,
    {AUDIENCE};
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = build_sources(monkeypatch, raw, "tiktok_ads", namespace="tiktok")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "tiktok.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    # Budgets are exact amounts; TikTok's UTC time text is an instant.
    assert rows(
        raw,
        "select campaign_id, advertiser_id, campaign_name, budget_amount, "
        "typeof(budget_amount), cast(created_at as varchar), typeof(created_at) "
        "from tiktok_staging.stg_tiktok_ads__campaigns",
    ) == [
        ("1", "7001", "Launch", Decimal(50), "DECIMAL(38,9)")
        + ("2026-01-05 08:30:00", "TIMESTAMP")
    ]
    assert rows(
        raw,
        "select ad_group_id, campaign_id, ad_group_name, bid_amount, budget_amount, "
        "cast(schedule_start_at as varchar), schedule_end_at "
        "from tiktok_staging.stg_tiktok_ads__ad_groups",
    ) == [
        ("11", "1", "Prospecting", Decimal("12.5"), Decimal(20))
        + ("2026-01-06 00:00:00", None)
    ]
    assert rows(
        raw,
        "select ad_id, ad_group_id, campaign_id, ad_name, landing_page_url, "
        "operation_status from tiktok_staging.stg_tiktok_ads__ads",
    ) == [("111", "11", "1", "Blanket video", "https://example.com/blankets", "ENABLE")]
    # The report day is the advertiser's day; a count TikTok left out is unknown.
    assert rows(
        raw,
        "select ad_id, report_date, spend_amount, impressions, clicks, reach, "
        "conversions, complete_payments, video_plays, video_views_p100, ad_shares, "
        "typeof(impressions) from tiktok_staging.stg_tiktok_ads__ad_daily_report "
        "order by report_date",
    ) == [
        ("111", date(2026, 11, 18), Decimal("1.5"), 100, 3, 90, 2, 1, 40, 5, None)
        + ("BIGINT",),
        ("111", date(2026, 11, 19), Decimal(0), 100, 3, 90, 2, 1, 40, 5, None)
        + ("BIGINT",),
    ]


def test_an_ad_reported_twice_for_a_day_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "tiktok.duckdb"
    write_raw(
        raw,
        "insert into raw_tiktok_ads.ad_daily_report "
        "select * from raw_tiktok_ads.ad_daily_report limit 1;",
    )

    with pytest.raises(RuntimeError, match="tiktok_ads_ad_daily_report_unique_key"):
        build(raw, monkeypatch)


def test_a_value_that_is_not_a_number_is_refused_not_emptied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Staging is views, so the cast runs when the column is read."""
    raw = tmp_path / "tiktok.duckdb"
    write_raw(raw, "update raw_tiktok_ads.ad_daily_report set spend = 'n/a';")
    build(raw, monkeypatch)

    with pytest.raises(duckdb.ConversionException, match="n/a"):
        _ = rows(
            raw,
            "select spend_amount from tiktok_staging.stg_tiktok_ads__ad_daily_report",
        )


def test_breakdowns_creatives_and_spark_posts_join_back_to_ads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "tiktok.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select report_date, video_views_2s, video_views_6s, video_views_p25, "
        "average_play_seconds, average_play_seconds_per_user, ad_follows, "
        "profile_visits from tiktok_staging.stg_tiktok_ads__ad_daily_report "
        "order by report_date limit 1",
    ) == [(date(2026, 11, 18), 20, 10, 9, Decimal("4.25"), Decimal("6.1"), 1, 3)]
    # An hour is the advertiser's own: its day and hour of the day.
    assert rows(
        raw,
        "select report_date, report_hour, spend_amount, complete_payments, "
        "video_views_2s, typeof(report_hour) "
        "from tiktok_staging.stg_tiktok_ads__ad_hourly_report order by report_hour",
    ) == [
        (date(2026, 11, 18), 9, Decimal("0.75"), 1, 20, "BIGINT"),
        (date(2026, 11, 18), 23, Decimal("0.75"), 1, 20, "BIGINT"),
    ]
    assert rows(
        raw,
        "select age_band, gender, spend_amount, video_views_p75 "
        "from tiktok_staging.stg_tiktok_ads__ad_age_gender_daily_report "
        "order by age_band",
    ) == [
        ("AGE_18_24", "FEMALE", Decimal("0.75"), 6),
        ("AGE_25_34", "FEMALE", Decimal("0.75"), 6),
    ]
    assert rows(
        raw,
        "select device_platform, placement, platform.impressions "
        "from tiktok_staging.stg_tiktok_ads__ad_platform_daily_report as platform "
        "join tiktok_staging.stg_tiktok_ads__ad_placement_daily_report "
        "using (ad_id, report_date)",
    ) == [("IOS", "PLACEMENT_TIKTOK", 50)]
    # Every creative an ad uses joins back to it.
    assert rows(
        raw,
        "select ads.ad_id, videos.duration_seconds, videos.is_displayable, "
        "cast(videos.created_at as varchar), images.image_id, "
        "images.is_displayable, posts.tiktok_name, "
        "cast(posts.authorized_until as varchar), identities.display_name "
        "from tiktok_staging.stg_tiktok_ads__ads as ads "
        "join tiktok_staging.stg_tiktok_ads__videos as videos using (video_id) "
        "join tiktok_staging.stg_tiktok_ads__ad_images as ad_images using (ad_id) "
        "join tiktok_staging.stg_tiktok_ads__images as images "
        "on ad_images.image_id = images.image_id "
        "join tiktok_staging.stg_tiktok_ads__spark_ad_posts as posts "
        "using (spark_ad_post_id) "
        "join tiktok_staging.stg_tiktok_ads__identities as identities "
        "on ads.identity_id = identities.identity_id",
    ) == [
        ("111", Decimal("15.2"), True, "2026-01-05 08:30:00", "img1", False)
        + ("fixture", "2026-12-31 00:00:00", "the client")
    ]
    assert rows(
        raw,
        "select image_id, image_position from tiktok_staging.stg_tiktok_ads__ad_images "
        "order by image_position",
    ) == [("img1", 0), ("img2", 1)]
