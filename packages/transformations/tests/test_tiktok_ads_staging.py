"""TikTok Ads comes through staging renamed, typed and keyed. The loader keeps
every value as TikTok's text; staging gives each its real type."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.client_files import write_client
from tests.model_build import build_models

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_tiktok_ads__campaigns",
    "+stg_tiktok_ads__ad_groups",
    "+stg_tiktok_ads__ads",
    "+stg_tiktok_ads__ad_daily_report",
)
STATUS = "'ENABLE' as operation_status, 'CAMPAIGN_STATUS_ENABLE' as secondary_status"
TIMES = "'2026-01-05 08:30:00' as create_time, '2026-02-01 00:00:00' as modify_time"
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
    'v1' as video_id, 'i1' as identity_id, {STATUS}, {TIMES};

create table raw_tiktok_ads.ad_daily_report as
select '7001' as advertiser_id, '111' as ad_id, day as stat_time_day,
    spend, '100' as impressions, '3' as clicks, '90' as reach,
    '2' as conversion, '1' as complete_payment, '40' as video_play_actions,
    '5' as video_views_p100, '4' as likes, '0' as comments,
    cast(null as varchar) as shares
from (
    values ('2026-11-18 00:00:00', '1.50'), ('2026-11-19 00:00:00', '0')
) as rows(day, spend);
"""


def build(root: Path, raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Build through the model gates: the manifest checks, every test, and
    declared column types against the built ones."""
    for name, value in write_client(root, "tiktok_ads").items():
        monkeypatch.setenv(name, value)
    _ = build_models(raw, namespace="tiktok")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def rows(raw: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(raw), read_only=True) as db:
        return db.execute(sql).fetchall()


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "tiktok.duckdb"
    write_raw(raw)

    build(tmp_path, raw, monkeypatch)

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
        build(tmp_path, raw, monkeypatch)


def test_a_value_that_is_not_a_number_is_refused_not_emptied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Staging is views, so the cast runs when the column is read."""
    raw = tmp_path / "tiktok.duckdb"
    write_raw(raw, "update raw_tiktok_ads.ad_daily_report set spend = 'n/a';")
    build(tmp_path, raw, monkeypatch)

    with pytest.raises(duckdb.ConversionException, match="n/a"):
        _ = rows(
            raw,
            "select spend_amount from tiktok_staging.stg_tiktok_ads__ad_daily_report",
        )
