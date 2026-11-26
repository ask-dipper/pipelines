"""Gift cards, store credit and subscriptions come through staging renamed,
typed and keyed, with nothing decided for the reader."""

from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_shopify_gift_cards__daily_totals",
    "+stg_shopify_store_credit_summaries__daily_balances",
    "+stg_shopify_store_credit_transactions__transactions",
    "+stg_shopify_subscriptions__daily_counts",
)
SHOP = "gid://shopify/Shop/1"
# Staging stores UTC instants without a zone.
OCCURRED = datetime(2026, 11, 1, 14, 30, 15, tzinfo=UTC).replace(tzinfo=None)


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
create schema raw_gift_cards;
create table raw_gift_cards.gift_cards as
select '{SHOP}' as shop_id, date '2026-11-01' as day, currency as currency_code,
    cast(100 as decimal(38, 9)) as starting_gift_card_balance,
    cast(0 as decimal(38, 9)) as issued_gift_card_balance,
    cast(25 as decimal(38, 9)) as sold_gift_card_balance,
    cast(-5 as decimal(38, 9)) as adjusted_gift_card_value,
    cast(null as decimal(38, 9)) as disabled_gift_card_value,
    cast(120 as decimal(38, 9)) as ending_gift_card_balance,
    cast(20 as decimal(38, 9)) as gift_card_balance_net_change,
    cast(0 as bigint) as gift_cards_issued,
    cast(1 as bigint) as gift_cards_adjusted,
    cast(0 as bigint) as gift_cards_disabled, {METADATA}
from (values ('USD'), ('CAD')) as rows(currency);

create schema raw_credit_summaries;
create table raw_credit_summaries.store_credit_summaries as
select '{SHOP}' as shop_id, date '2026-11-01' as day, 'USD' as currency_code,
    cast(10.5 as decimal(38, 9)) as starting_store_credit_balance,
    cast(22.5 as decimal(38, 9)) as ending_store_credit_balance,
    cast(12 as decimal(38, 9)) as store_credit_balance_net_change, {METADATA};

create schema raw_credit_transactions;
create table raw_credit_transactions.store_credit_transactions as
select '{SHOP}' as shop_id, date '2026-11-01' as day, number as store_credit_id,
    timestamptz '2026-11-01 14:30:15+00' as occurred_at,
    'Order refund' as store_credit_event, 'Shopify' as store_credit_source,
    'USD' as currency_code,
    cast(null as timestamptz) as store_credit_expires_at,
    'gid://shopify/Customer/42' as customer_id,
    'gid://shopify/Order/1001' as order_id,
    cast(null as varchar) as company_id,
    cast(null as varchar) as company_location_id,
    cast(12 as decimal(38, 9)) as credited_store_credit_value,
    cast(0 as decimal(38, 9)) as debited_store_credit_value,
    cast(0 as decimal(38, 9)) as expired_store_credit_value, {METADATA}
from (values ('7'), ('8')) as rows(number);

create schema raw_subscriptions;
create table raw_subscriptions.subscriptions as
select '{SHOP}' as shop_id, date '2026-11-01' as day,
    cast(40 as bigint) as active_subscriptions,
    cast(3 as bigint) as subscriptions_added,
    cast(1 as bigint) as subscriptions_canceled, {METADATA};
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Build the four sources through the model gates: the manifest checks,
    every test, and declared column types against the built ones."""
    _ = build_sources(
        monkeypatch,
        raw,
        "shopify_gift_cards",
        "shopify_store_credit_summaries",
        "shopify_store_credit_transactions",
        "shopify_subscriptions",
        namespace="finance",
        datasets={
            "SHOPIFY_GIFT_CARDS_DATASET": "raw_gift_cards",
            "SHOPIFY_STORE_CREDIT_SUMMARIES_DATASET": "raw_credit_summaries",
            "SHOPIFY_STORE_CREDIT_TRANSACTIONS_DATASET": "raw_credit_transactions",
            "SHOPIFY_SUBSCRIPTIONS_DATASET": "raw_subscriptions",
        },
    )


def write_raw(raw: Path, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)


def test_finance_reports_are_renamed_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "finance.duckdb"
    write_raw(raw)

    build(raw, monkeypatch)

    # Signs and unknown amounts stay as Shopify gave them.
    assert rows(
        raw,
        "select currency_code, adjusted_amount, disabled_amount, "
        "ending_balance_amount, gift_cards_adjusted "
        "from finance_staging.stg_shopify_gift_cards__daily_totals "
        "order by currency_code",
    ) == [
        ("CAD", Decimal(-5), None, Decimal(120), 1),
        ("USD", Decimal(-5), None, Decimal(120), 1),
    ]
    assert rows(
        raw,
        "select day, starting_balance_amount, ending_balance_amount "
        "from finance_staging.stg_shopify_store_credit_summaries__daily_balances",
    ) == [(date(2026, 11, 1), Decimal("10.5"), Decimal("22.5"))]
    assert rows(
        raw,
        "select transaction_id, occurred_at, event_type, customer_id, credited_amount "
        "from finance_staging.stg_shopify_store_credit_transactions__transactions "
        "order by transaction_id",
    ) == [
        (
            number,
            OCCURRED,
            "Order refund",
            "gid://shopify/Customer/42",
            Decimal(12),
        )
        for number in ("7", "8")
    ]
    assert rows(
        raw,
        "select active_subscriptions, subscriptions_added, subscriptions_canceled "
        "from finance_staging.stg_shopify_subscriptions__daily_counts",
    ) == [(40, 3, 1)]


def test_a_store_credit_transaction_twice_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "finance.duckdb"
    write_raw(
        raw,
        "insert into raw_credit_transactions.store_credit_transactions "
        "select * replace (date '2026-11-02' as day) "
        "from raw_credit_transactions.store_credit_transactions "
        "where store_credit_id = '7';",
    )

    with pytest.raises(
        RuntimeError, match="shopify_store_credit_transactions_transactions_unique_key"
    ):
        build(raw, monkeypatch)
