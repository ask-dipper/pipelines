"""Northbeam comes through staging renamed, typed and keyed. The loader keeps
Northbeam's values as text, empty for none, and its day as a date; staging
gives each value its real type and names the accounting modes as Northbeam's
API does."""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence, text
from tests.model_build import Staging, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+stg_northbeam__ad_attribution_daily")
INVENTORY = (
    Path(__file__).parents[1]
    / "src"
    / "analytics_transformations"
    / "source_fields.json"
)
SALE = {
    "date": "date '2026-11-21'",
    "campaign_name": "'Holiday'",
    "campaign_id": "'c1'",
    "adset_name": "'Prospecting'",
    "adset_id": "'s1'",
    "ad_name": "'Video'",
    "ad_id": "'a1'",
    "kind": "''",
    "platform": "'fb'",
    "breakdown_category_northbeam": "'Paid'",
    "breakdown_platform_northbeam": "'Social'",
    "breakdown_revenue_source_northbeam": "'Store'",
    "breakdown_targeting_northbeam": "'Repeat'",
    "transactions_returning": "'1'",
    "revenue_returning": "''",
    "revenue_attributed_returning": "'15.25'",
    "status": "'Active'",
    "accounting_mode": "'Accrual performance'",
    "attribution_model": "'Clicks + Modeled Views'",
    "attribution_model_id": "'northbeam_custom__va'",
    "attribution_window": "'1'",
    "spend": "'2004.4100000000003'",
    "impressions": "'1500'",
    "visits": "'12'",
    "new_visits": "'7'",
    "transactions": "'1.5'",
    "transactions_first_time": "'0.5'",
    "revenue": "''",
    "revenue_first_time": "''",
    "revenue_attributed": "'55.5'",
    "revenue_attributed_first_time": "'40.25'",
}


def select(values: dict[str, str]) -> str:
    """Every column dbt declares for the sales table, from ``values``."""
    inventory = mapping(read_json(INVENTORY))
    names = [
        text(found)
        for found in sequence(inventory["source.analytics_toolkit.northbeam.sales"])
    ]
    return "select " + ", ".join(f"{values[name]} as {name}" for name in names)


def sale(values: dict[str, str]) -> str:
    """Insert a sale that differs from ``SALE`` in ``values``."""
    return f"insert into raw_northbeam.sales {select(SALE | values)};\n"


STAGING = Staging(
    ("northbeam",),
    namespace="northbeam",
    raw="create schema raw_northbeam;\n"
    f"create table raw_northbeam.sales as {select(SALE)};\n",
)


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "northbeam.duckdb"
    cash = {
        "accounting_mode": "'Cash snapshot'",
        "attribution_window": "'lifetime'",
        "status": "''",
        # Cash rows carry revenue in rev, accrual rows in revAttributed.
        "revenue": "'60'",
        "revenue_returning": "'19'",
        "revenue_attributed_returning": "''",
        "revenue_first_time": "'41'",
        "revenue_attributed": "''",
        "revenue_attributed_first_time": "''",
    }
    _ = STAGING.build(monkeypatch, raw, sale(cash))
    assert rows(
        raw,
        "select category, returning_attributed_orders, returning_revenue_amount "
        "from northbeam_staging.stg_northbeam__ad_attribution_daily "
        "order by accounting_mode",
    ) == [("Paid", 1, Decimal("15.25")), ("Paid", 1, 19)]

    assert rows(
        raw,
        "select report_date, ad_set_id, traffic_kind, ad_status, accounting_mode, "
        "attribution_model_id, attribution_window, spend_amount, "
        "typeof(spend_amount), impressions, visits, new_visits, attributed_orders, "
        "first_time_attributed_orders, revenue_amount, first_time_revenue_amount "
        "from northbeam_staging.stg_northbeam__ad_attribution_daily "
        "order by accounting_mode",
    ) == [
        (date(2026, 11, 21), "s1", "", "Active", "accrual", "northbeam_custom__va")
        + ("1", Decimal("2004.41"), "DECIMAL(38,9)", 1500, 12, 7, Decimal("1.5"))
        + (Decimal("0.5"), Decimal("55.5"), Decimal("40.25")),
        (date(2026, 11, 21), "s1", "", None, "cash", "northbeam_custom__va")
        + ("lifetime", Decimal("2004.41"), "DECIMAL(38,9)", 1500, 12, 7)
        + (Decimal("1.5"), Decimal("0.5"), Decimal("60"), Decimal("41")),
    ]


def test_an_unknown_accounting_mode_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "northbeam.duckdb"
    unknown = sale({"accounting_mode": "'Something new'"})

    with pytest.raises(RuntimeError, match="not_null_stg_northbeam"):
        _ = STAGING.build(monkeypatch, raw, unknown)
