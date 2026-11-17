"""Google Ads comes through staging renamed, typed and keyed. The loader keeps
every value as Google's text; staging gives each its real type and turns
micros into currency amounts."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.client_files import write_client
from tests.model_build import build_models

REPORTS = (
    "campaign_daily",
    "ad_daily",
    "shopping_product_daily",
    "keyword_daily",
    "geo_daily",
)
# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_google_ads__customers",
    "+stg_google_ads__campaigns",
    "+stg_google_ads__ad_groups",
    "+stg_google_ads__ads",
    *(f"+stg_google_ads__{report}" for report in REPORTS),
)
# What every report row carries after its own key.
METRICS = """
    '2026-11-18' as date, '100' as impressions, '3' as clicks,
    '1500000' as cost_micros, '1.5' as conversions,
    '42.25' as conversions_value, '2' as all_conversions,
    '50' as all_conversions_value, cast(null as varchar) as view_through_conversions
"""
ACCOUNT = "'1234567890' as customer_id"
RAW = f"""
create schema raw_google_ads;
create table raw_google_ads.customer as
select {ACCOUNT}, 'Fixture Blankets' as descriptive_name,
    'USD' as currency_code, 'America/New_York' as time_zone,
    'ENABLED' as status, 'false' as manager, 'true' as test_account;

create table raw_google_ads.campaigns as
select {ACCOUNT}, '1' as campaign_id, 'Brand' as campaign_name,
    'ENABLED' as status, 'SERVING' as serving_status,
    'ELIGIBLE' as primary_status, 'SEARCH' as advertising_channel_type,
    cast(null as varchar) as advertising_channel_sub_type,
    'MAXIMIZE_CONVERSION_VALUE' as bidding_strategy_type,
    '2026-01-01 00:00:00' as start_date_time,
    cast(null as varchar) as end_date_time, '50000000' as budget_amount_micros;

create table raw_google_ads.ad_groups as
select {ACCOUNT}, '11' as ad_group_id, '1' as campaign_id,
    'Blankets' as ad_group_name, 'ENABLED' as status,
    'SEARCH_STANDARD' as type, '1250000' as cpc_bid_micros;

create table raw_google_ads.ads as
select {ACCOUNT}, ad_group_id, '111' as ad_id, '1' as campaign_id,
    cast(null as varchar) as ad_name, 'RESPONSIVE_SEARCH_AD' as ad_type,
    'ENABLED' as status, 'APPROVED' as approval_status,
    '["https://example.com/a"]' as final_urls
from (values ('11'), ('12')) as rows(ad_group_id);

create table raw_google_ads.campaign_daily as
select {ACCOUNT}, '1' as campaign_id, {METRICS};
create table raw_google_ads.ad_daily as
select {ACCOUNT}, '11' as ad_group_id, '111' as ad_id, {METRICS};
create table raw_google_ads.shopping_product_daily as
select {ACCOUNT}, '1' as campaign_id, 'sku-1' as product_item_id, {METRICS};
create table raw_google_ads.keyword_daily as
select {ACCOUNT}, '11' as ad_group_id, '900' as criterion_id,
    'wool blanket' as keyword_text, 'PHRASE' as match_type, {METRICS};
create table raw_google_ads.geo_daily as
select {ACCOUNT}, '1' as campaign_id, '2840' as country_criterion_id,
    'LOCATION_OF_PRESENCE' as location_type, {METRICS};
"""


def build(root: Path, raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Build through the model gates: the manifest checks, every test, and
    declared column types against the built ones."""
    for name, value in write_client(root, "google_ads").items():
        monkeypatch.setenv(name, value)
    _ = build_models(raw, namespace="google")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def rows(raw: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(raw), read_only=True) as db:
        return db.execute(sql).fetchall()


def test_text_becomes_typed_and_micros_become_amounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "google.duckdb"
    write_raw(raw)

    build(tmp_path, raw, monkeypatch)

    assert rows(
        raw,
        "select customer_id, customer_name, currency_code, time_zone, is_manager, "
        "is_test_account from google_staging.stg_google_ads__customers",
    ) == [("1234567890", "Fixture Blankets", "USD", "America/New_York", False, True)]
    # 50,000,000 micros is 50 units of the account currency.
    assert rows(
        raw,
        "select campaign_id, campaign_name, budget_amount, typeof(budget_amount), "
        "start_date_time, end_date_time from google_staging.stg_google_ads__campaigns",
    ) == [("1", "Brand", Decimal(50), "DECIMAL(38,9)", "2026-01-01 00:00:00", None)]
    assert rows(
        raw,
        "select ad_group_id, campaign_id, ad_group_type, cpc_bid_amount "
        "from google_staging.stg_google_ads__ad_groups",
    ) == [("11", "1", "SEARCH_STANDARD", Decimal("1.25"))]
    # An ad ID is unique only within its ad group.
    assert rows(
        raw,
        "select ad_group_id, ad_id, ad_name, final_urls "
        "from google_staging.stg_google_ads__ads order by ad_group_id",
    ) == [
        ("11", "111", None, '["https://example.com/a"]'),
        ("12", "111", None, '["https://example.com/a"]'),
    ]
    # Conversions can be fractional; a count Google left out is unknown.
    metrics = (date(2026, 11, 18), 100, 3, Decimal("1.5"), Decimal("1.5"))
    metrics += (Decimal("42.25"), Decimal(2), Decimal(50), None)
    for report in REPORTS:
        assert rows(
            raw,
            "select report_date, impressions, clicks, cost_amount, conversions, "
            "conversions_value_amount, all_conversions, "
            "all_conversions_value_amount, view_through_conversions "
            f"from google_staging.stg_google_ads__{report}",
        ) == [metrics], report
    assert rows(
        raw,
        "select ad_group_id, criterion_id, keyword_text, match_type "
        "from google_staging.stg_google_ads__keyword_daily",
    ) == [("11", "900", "wool blanket", "PHRASE")]
    assert rows(
        raw,
        "select campaign_id, country_criterion_id, location_type "
        "from google_staging.stg_google_ads__geo_daily",
    ) == [("1", "2840", "LOCATION_OF_PRESENCE")]


def test_a_campaign_reported_twice_for_a_day_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "google.duckdb"
    write_raw(
        raw,
        "insert into raw_google_ads.campaign_daily "
        "select * from raw_google_ads.campaign_daily;",
    )

    with pytest.raises(RuntimeError, match="google_ads_campaign_daily_unique_key"):
        build(tmp_path, raw, monkeypatch)


def test_a_cost_that_is_not_a_number_is_refused_not_emptied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Staging is views, so the cast runs when the column is read."""
    raw = tmp_path / "google.duckdb"
    write_raw(raw, "update raw_google_ads.campaign_daily set cost_micros = 'n/a';")
    build(tmp_path, raw, monkeypatch)

    with pytest.raises(duckdb.ConversionException, match="n/a"):
        _ = rows(
            raw, "select cost_amount from google_staging.stg_google_ads__campaign_daily"
        )
