"""Sessions, landing pages and sale costs come through staging renamed, typed
and keyed, with nothing decided for the reader."""

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence, text
from tests.model_build import Staging, rows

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


def bounds(day: str = "date '2026-11-01'") -> str:
    """What every report row carries besides its own columns: the shop's
    time zone and ``day``'s bounds in it."""
    return f"""
    'America/New_York' as shop_time_zone,
    timezone('America/New_York', cast({day} as timestamp)) as day_start,
    timezone('America/New_York', cast({day} + 1 as timestamp)) as day_end,
    true as is_day_closed
"""


METADATA = bounds()
RAW = f"""
create schema raw_shopify_sessions;
create table raw_shopify_sessions.sessions as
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

create schema raw_shopify_landing_pages;
create table raw_shopify_landing_pages.landing_pages as
select 'gid://shopify/Shop/1' as shop_id, day, 'product' as landing_page_type,
    '/products/Case' as landing_page_path, false as is_bot,
    cast(9 as bigint) as sessions, cast(4 as bigint) as bounces,
    cast(20 as bigint) as pageviews,
    cast(2 as bigint) as sessions_with_cart_additions,
    cast(1 as bigint) as sessions_that_completed_checkout, {bounds("day")}
from (values (date '2026-11-01'), (date '2026-11-02')) as rows(day);

create schema raw_shopify_costs;
create table raw_shopify_costs.costs as
select 'gid://shopify/Shop/1' as shop_id, date '2026-11-01' as day,
    'gid://shopify/Sale/' || number as sale_id,
    cast(amount as decimal(38, 9)) as cost, 'USD' as currency_code, {METADATA}
from (values (11, 4.5), (12, 0)) as rows(number, amount);
"""


def utc(instant: datetime) -> datetime:
    """Staging stores UTC instants without a zone."""
    return instant.replace(tzinfo=None)


STAGING = Staging(
    ("shopify_sessions", "shopify_landing_pages", "shopify_costs"),
    namespace="reports",
    raw=RAW,
)


def test_reports_are_renamed_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "reports.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    # An instant is stored in UTC; an unknown bot classification stays unknown.
    assert rows(
        raw,
        "select day, hour_started_at, device_type, marketing_channel, is_bot, "
        "sessions, "
        "sessions_that_completed_checkout, shop_time_zone, is_day_closed "
        "from reports_staging.stg_shopify_sessions__sessions order by device_type",
    ) == [
        (
            date(2026, 11, 1),
            utc(datetime(2026, 11, 1, 10, tzinfo=UTC)),
            "desktop",
            None,
            None,
            3,
            0,
            "America/New_York",
            True,
        ),
        (
            date(2026, 11, 1),
            utc(datetime(2026, 11, 1, 10, tzinfo=UTC)),
            "mobile",
            None,
            False,
            3,
            0,
            "America/New_York",
            True,
        ),
    ]
    # Each shop-local day keeps its bounds as UTC instants: November 1 in New
    # York is 25 hours long. The path keeps its case.
    assert rows(
        raw,
        "select day, day_started_at, day_ended_at, landing_page_path, sessions "
        "from reports_staging.stg_shopify_landing_pages__landing_pages order by day",
    ) == [
        (
            date(2026, 11, 1),
            utc(datetime(2026, 11, 1, 4, tzinfo=UTC)),
            utc(datetime(2026, 11, 2, 5, tzinfo=UTC)),
            "/products/Case",
            9,
        ),
        (
            date(2026, 11, 2),
            utc(datetime(2026, 11, 2, 5, tzinfo=UTC)),
            utc(datetime(2026, 11, 3, 5, tzinfo=UTC)),
            "/products/Case",
            9,
        ),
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


@pytest.mark.parametrize(
    ("table", "test"),
    [
        ("raw_shopify_sessions.sessions", "shopify_sessions_sessions_unique_grain"),
        (
            "raw_shopify_landing_pages.landing_pages",
            "shopify_landing_pages_landing_pages_unique_grain",
        ),
    ],
)
def test_a_report_row_read_twice_fails_its_grain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, table: str, test: str
) -> None:
    # The doubled sessions rows include NULL groups, which the test counts
    # as equal, so a nullable grouping column cannot hide a doubled day.
    raw = tmp_path / "reports.duckdb"
    with pytest.raises(RuntimeError, match=test):
        _ = STAGING.build(
            monkeypatch, raw, f"insert into {table} select * from {table};"
        )


def test_a_shop_in_another_zone_than_the_reporting_zone_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The client reports in New York. A Los Angeles shop's report days start
    # three hours after order dates do, so a join on date would misattribute.
    built = STAGING.build(
        monkeypatch,
        tmp_path / "reports.duckdb",
        "update raw_shopify_costs.costs set shop_time_zone = 'America/Los_Angeles';",
    )

    # dbt shortens long test names, so name each test by the model it checks.
    nodes = mapping(mapping(read_json(built / "manifest.json"))["nodes"])
    statuses = {
        text(mapping(nodes[text(result["unique_id"])])["attached_node"]): text(
            result["status"]
        )
        for result in map(
            mapping, sequence(mapping(read_json(built / "run_results.json"))["results"])
        )
        if text(result["unique_id"]).startswith(
            "test.analytics_toolkit.matches_reporting"
        )
    }
    assert statuses == {
        "model.analytics_toolkit.stg_shopify_costs__sale_costs": "warn",
        "model.analytics_toolkit.stg_shopify_landing_pages__landing_pages": "pass",
        "model.analytics_toolkit.stg_shopify_sessions__sessions": "pass",
    }
