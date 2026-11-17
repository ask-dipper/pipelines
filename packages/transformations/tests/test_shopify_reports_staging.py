"""Sessions, landing pages and sale costs come through staging renamed, typed
and keyed, with nothing decided for the reader."""

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.client_files import write_client
from tests.model_build import build_models

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_shopify_sessions__sessions",
    "+stg_shopify_landing_pages__landing_pages",
    "+stg_shopify_costs__sale_costs",
)
ROOT = Path(__file__).parents[1]
MODELS = (
    "stg_shopify_sessions__sessions",
    "stg_shopify_landing_pages__landing_pages",
    "stg_shopify_costs__sale_costs",
)
# What every report row carries besides its own columns.
METADATA = """
    'run-1' as _run_id,
    timestamptz '2026-11-02 09:00:00+00' as _observed_at,
    '2026-10' as _api_version,
    cast(1 as bigint) as _extraction_revision
"""
RAW = f"""
create schema raw_sessions;
create table raw_sessions.sessions as
select 'gid://shopify/Shop/1' as shop_id, date '2026-11-01' as day,
    timestamptz '2026-11-01 05:00:00-05' as hour,
    device as device_type, 'US' as country_code, 'direct' as traffic_type,
    cast(null as varchar) as marketing_channel, bot as is_bot,
    cast(3 as bigint) as sessions,
    cast(2 as bigint) as sessions_with_cart_additions,
    cast(1 as bigint) as sessions_that_reached_checkout,
    cast(0 as bigint) as sessions_that_completed_checkout, {METADATA}
from (
    values ('mobile', false), ('desktop', cast(null as boolean))
) as rows(device, bot);

create schema raw_landing;
create table raw_landing.landing_pages as
select 'gid://shopify/Shop/1' as shop_id, day, 'product' as landing_page_type,
    '/products/Case' as landing_page_path, false as is_bot,
    cast(9 as bigint) as sessions, cast(4 as bigint) as bounces,
    cast(20 as bigint) as pageviews,
    cast(2 as bigint) as sessions_with_cart_additions,
    cast(1 as bigint) as sessions_that_completed_checkout, {METADATA}
from (values (date '2026-11-01'), (date '2026-11-02')) as rows(day);
create table raw_landing.landing_pages_report_days as
select 'gid://shopify/Shop/1' as shop_id, date '2026-11-01' as day,
    'run-1' as run_id, 'America/New_York' as shop_time_zone,
    timestamptz '2026-11-01 04:00:00+00' as window_start,
    timestamptz '2026-11-02 05:00:00+00' as window_end,
    timestamptz '2026-11-02 09:00:00+00' as observed_at, true as is_closed,
    cast(1 as bigint) as rows_loaded, '2026-10' as api_version,
    cast(1 as bigint) as extraction_revision;

create schema raw_costs;
create table raw_costs.costs as
select 'gid://shopify/Shop/1' as shop_id, date '2026-11-01' as day,
    'gid://shopify/Sale/' || number as sale_id,
    cast(amount as decimal(38, 9)) as cost, 'USD' as currency_code, {METADATA}
from (values (11, 4.5), (12, 0)) as rows(number, amount);
"""


def build(root: Path, raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Build the three sources through the model gates: the manifest checks,
    every test, and declared column types against the built ones."""
    client = write_client(
        root, "shopify_sessions", "shopify_landing_pages", "shopify_costs"
    )
    datasets = {
        "SHOPIFY_SESSIONS_DATASET": "raw_sessions",
        "SHOPIFY_LANDING_PAGES_DATASET": "raw_landing",
        "SHOPIFY_COSTS_DATASET": "raw_costs",
    }
    for name, value in (client | datasets).items():
        monkeypatch.setenv(name, value)
    _ = build_models(raw, namespace="reports")


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def rows(raw: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(raw), read_only=True) as db:
        return db.execute(sql).fetchall()


def test_reports_are_renamed_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "reports.duckdb"
    write_raw(raw)

    build(tmp_path, raw, monkeypatch)

    # An instant is stored in UTC; an unknown bot classification stays unknown.
    assert rows(
        raw,
        "select day, hour_started_at, device_type, marketing_channel, is_bot, "
        "sessions, "
        "sessions_that_completed_checkout, source_run_id, source_observed_at "
        "from reports_staging.stg_shopify_sessions__sessions order by device_type",
    ) == [
        (
            date(2026, 11, 1),
            datetime(2026, 11, 1, 10),  # noqa: DTZ001  # staging stores UTC instants without a zone
            "desktop",
            None,
            None,
            3,
            0,
            "run-1",
            datetime(2026, 11, 2, 9),  # noqa: DTZ001  # staging stores UTC instants without a zone
        ),
        (
            date(2026, 11, 1),
            datetime(2026, 11, 1, 10),  # noqa: DTZ001  # staging stores UTC instants without a zone
            "mobile",
            None,
            False,
            3,
            0,
            "run-1",
            datetime(2026, 11, 2, 9),  # noqa: DTZ001  # staging stores UTC instants without a zone
        ),
    ]
    # The day's start comes from the day's own load record; a day whose record
    # has not loaded yet has none. The path keeps its case.
    assert rows(
        raw,
        "select day, day_started_at, landing_page_path, sessions, bounces, pageviews "
        "from reports_staging.stg_shopify_landing_pages__landing_pages order by day",
    ) == [
        (date(2026, 11, 1), datetime(2026, 11, 1, 4), "/products/Case", 9, 4, 20),  # noqa: DTZ001  # staging stores UTC instants without a zone
        (date(2026, 11, 2), None, "/products/Case", 9, 4, 20),
    ]
    # A recorded cost of zero is a cost; staging adds no sale and drops none.
    assert rows(
        raw,
        "select shop_id, day, sale_id, cost_amount, currency_code, "
        "typeof(cost_amount) from reports_staging.stg_shopify_costs__sale_costs "
        "order by sale_id",
    ) == [
        (
            "gid://shopify/Shop/1",
            date(2026, 11, 1),
            "gid://shopify/Sale/11",
            Decimal("4.5"),
            "USD",
            "DECIMAL(38,9)",
        ),
        (
            "gid://shopify/Shop/1",
            date(2026, 11, 1),
            "gid://shopify/Sale/12",
            Decimal(0),
            "USD",
            "DECIMAL(38,9)",
        ),
    ]


def test_a_sale_with_two_costs_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "reports.duckdb"
    write_raw(
        raw,
        "insert into raw_costs.costs select * replace (date '2026-11-02' as day) "
        "from raw_costs.costs where sale_id = 'gid://shopify/Sale/11';",
    )

    with pytest.raises(RuntimeError, match="shopify_costs_sale_costs_unique_key"):
        build(tmp_path, raw, monkeypatch)
