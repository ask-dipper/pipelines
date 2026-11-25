"""Offline finance report extraction contracts, using the real pinned GraphQL
client."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.jsonvalue import JsonObject, as_object
from analytics_ingestion.shopify.reports import ReportKind, report_rows
from tests.test_report_source import DAY as LOAD_DAY
from tests.test_report_source import Reports as SourceReports
from tests.test_report_source import load, query
from tests.test_shopify_reports import DAY, ZONE, Reports, page


def gift_card_day(currency: str | None = "USD", **changes: object) -> JsonObject:
    return {
        "day": "2026-11-01",
        "gift_card_currency": currency,
        "starting_gift_card_balance": "100.00",
        "issued_gift_card_balance": "0.00",
        "sold_gift_card_balance": "25.00",
        "adjusted_gift_card_value": "-5.00",
        "disabled_gift_card_value": "0.00",
        "ending_gift_card_balance": "120.00",
        "gift_card_balance_net_change": "20.00",
        "gift_cards_issued": "0",
        "gift_cards_adjusted": "1",
        "gift_cards_disabled": "0",
        **changes,
    }


def test_gift_cards_read_a_day_per_currency_with_exact_amounts() -> None:
    fake = Reports([page([gift_card_day(), gift_card_day("CAD")])])

    rows = report_rows(fake.client, "gift_cards", DAY, ZONE)

    assert [
        (row["currency_code"], row["ending_gift_card_balance"]) for row in rows
    ] == [
        ("USD", Decimal("120.00")),
        ("CAD", Decimal("120.00")),
    ]
    assert rows[0]["adjusted_gift_card_value"] == Decimal("-5.00")
    assert rows[0]["gift_cards_adjusted"] == 1
    assert rows[0]["day"] == DAY
    query = str(as_object(fake.calls[0]["variables"], "variables")["query"])
    assert query.startswith("FROM gift_cards SHOW starting_gift_card_balance, ")
    assert (
        "GROUP BY gift_card_currency TIMESERIES day SINCE 2026-11-01 UNTIL 2026-11-01 "
        "ORDER BY day ASC, gift_card_currency ASC LIMIT 5000 OFFSET 0"
    ) in query


def test_a_currency_twice_or_another_day_fails() -> None:
    twice = Reports([page([gift_card_day(), gift_card_day()])])
    with pytest.raises(ShopifyIngestionError, match="twice"):
        report_rows(twice.client, "gift_cards", DAY, ZONE)
    other = Reports([page([gift_card_day(day="2026-11-02")])])
    with pytest.raises(ShopifyIngestionError, match="outside"):
        report_rows(other.client, "gift_cards", DAY, ZONE)


def test_an_empty_day_without_a_currency_has_no_row() -> None:
    empty = gift_card_day(
        None,
        **dict.fromkeys(("gift_cards_issued", "gift_cards_adjusted"), "0"),
        **dict.fromkeys(
            (
                "starting_gift_card_balance",
                "sold_gift_card_balance",
                "adjusted_gift_card_value",
                "ending_gift_card_balance",
                "gift_card_balance_net_change",
            )
        ),
    )
    assert report_rows(Reports([page([empty])]).client, "gift_cards", DAY, ZONE) == []
    with pytest.raises(ShopifyIngestionError, match="currency"):
        report_rows(
            Reports([page([gift_card_day(None)])]).client, "gift_cards", DAY, ZONE
        )


def test_store_credit_summaries_keep_unknown_amounts_unknown() -> None:
    fake = Reports(
        [
            page(
                [
                    {
                        "day": "2026-11-01",
                        "store_credit_currency": "USD",
                        "starting_store_credit_balance": "10.5",
                        "ending_store_credit_balance": None,
                        "store_credit_balance_net_change": 0,
                    }
                ]
            )
        ]
    )

    [row] = report_rows(fake.client, "store_credit_summaries", DAY, ZONE)

    assert row["starting_store_credit_balance"] == Decimal("10.5")
    assert row["ending_store_credit_balance"] is None
    assert row["store_credit_balance_net_change"] == Decimal(0)


def test_subscriptions_read_one_ungrouped_row_a_day() -> None:
    fake = Reports(
        [
            page(
                [
                    {
                        "day": "2026-11-01",
                        "active_subscriptions": "40",
                        "subscriptions_added": "3",
                        "subscriptions_canceled": "1",
                    }
                ]
            )
        ]
    )

    rows = report_rows(fake.client, "subscriptions", DAY, ZONE)

    assert rows == [
        {
            "day": DAY,
            "active_subscriptions": 40,
            "subscriptions_added": 3,
            "subscriptions_canceled": 1,
        }
    ]
    query = str(as_object(fake.calls[0]["variables"], "variables")["query"])
    assert "GROUP BY" not in query
    assert "TIMESERIES day SINCE 2026-11-01 UNTIL 2026-11-01 ORDER BY day ASC" in query


def credit(**changes: object) -> JsonObject:
    return {
        "store_credit_id": "7",
        "second": "2026-11-01T09:30:15",
        "store_credit_event": "Order refund",
        "store_credit_source": "Shopify",
        "store_credit_currency": "USD",
        "store_credit_expires_at": None,
        "customer_id": "42",
        "order_id": "1001",
        "company_id": None,
        "company_location_id": "",
        "credited_store_credit_value": "12.00",
        "debited_store_credit_value": "0.00",
        "expired_store_credit_value": "0.00",
        **changes,
    }


def test_store_credit_transactions_read_one_row_each_with_global_ids() -> None:
    fake = Reports(
        [
            page(
                [
                    credit(),
                    credit(
                        store_credit_id="8",
                        second="2026-11-01T23:59:59-04:00",
                        store_credit_expires_at="2027-11-01T00:00:00Z",
                        customer_id=42,
                        order_id=None,
                    ),
                ]
            )
        ]
    )

    first, second = report_rows(fake.client, "store_credit_transactions", DAY, ZONE)

    # Without an offset the time is the shop's: 09:30 EST on 1 November is 14:30 UTC.
    assert first["occurred_at"] == datetime(2026, 11, 1, 14, 30, 15, tzinfo=UTC)
    assert first["store_credit_id"] == "7"
    assert first["customer_id"] == "gid://shopify/Customer/42"
    assert first["order_id"] == "gid://shopify/Order/1001"
    assert first["company_id"] is None
    assert first["company_location_id"] is None
    assert first["credited_store_credit_value"] == Decimal("12.00")
    assert second["store_credit_expires_at"] == datetime(2027, 11, 1, tzinfo=UTC)
    assert second["customer_id"] == "gid://shopify/Customer/42"
    assert second["order_id"] is None
    query = str(as_object(fake.calls[0]["variables"], "variables")["query"])
    assert "customer_email" not in query
    assert "customer_name" not in query
    assert "GROUP BY store_credit_id, second, " in query
    assert "ORDER BY store_credit_id ASC LIMIT 5000 OFFSET 0" in query


@pytest.mark.parametrize(
    "changes",
    [
        {"store_credit_id": None},
        {"store_credit_id": "gid://shopify/Thing/1"},
        {"customer_id": "Ada"},
        {"second": "2026-11-02T09:30:15"},
        {"credited_store_credit_value": "12,00"},
    ],
)
def test_malformed_store_credit_transactions_fail(changes: JsonObject) -> None:
    fake = Reports([page([credit(**changes)])])
    with pytest.raises(ShopifyIngestionError):
        report_rows(fake.client, "store_credit_transactions", DAY, ZONE)


def test_a_store_credit_transaction_twice_fails() -> None:
    fake = Reports([page([credit(), credit(store_credit_event="Adjustment")])])
    with pytest.raises(ShopifyIngestionError, match="twice"):
        report_rows(fake.client, "store_credit_transactions", DAY, ZONE)


def test_store_credit_transactions_load_with_their_own_currency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    kind: ReportKind = "store_credit_transactions"
    reports = SourceReports(kind)
    reports.install(monkeypatch)
    reports.rows[LOAD_DAY] = [
        {
            "day": LOAD_DAY,
            "store_credit_id": "7",
            "occurred_at": datetime(2026, 10, 12, 16, 30, tzinfo=UTC),
            "store_credit_event": "Order refund",
            "store_credit_source": "Shopify",
            "currency_code": "CAD",
            "store_credit_expires_at": None,
            "customer_id": "gid://shopify/Customer/42",
            "order_id": "gid://shopify/Order/1001",
            "company_id": None,
            "company_location_id": None,
            "credited_store_credit_value": Decimal("12.00"),
            "debited_store_credit_value": None,
            "expired_store_credit_value": Decimal(0),
        }
    ]
    load(tmp_path, kind=kind)

    assert query(
        tmp_path,
        "select store_credit_id, customer_id, currency_code, "
        "credited_store_credit_value, debited_store_credit_value "
        "from shopify_store_credit_transactions_raw.store_credit_transactions",
        kind,
    ) == [("7", "gid://shopify/Customer/42", "CAD", Decimal(12), None)]
    assert query(
        tmp_path,
        "select rows_loaded from "
        "shopify_store_credit_transactions_raw.store_credit_transactions_report_days",
        kind,
    ) == [(1,)]


@pytest.mark.parametrize(
    "kind", ["gift_cards", "store_credit_summaries", "subscriptions"]
)
def test_finance_totals_create_their_tables_on_an_empty_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: ReportKind
) -> None:
    SourceReports(kind).install(monkeypatch)
    load(tmp_path, kind=kind)
    assert query(tmp_path, f"select count(*) from shopify_{kind}_raw.{kind}", kind) == [
        (0,)
    ]
