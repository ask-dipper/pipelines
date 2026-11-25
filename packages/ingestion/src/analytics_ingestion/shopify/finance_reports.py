"""Extract ShopifyQL gift card, store credit and subscription reports for one
shop-local calendar day.

Gift cards, store credit summaries and subscriptions are Shopify's own daily
totals: money and counts per day (gift cards and store credit also per
currency). They carry no card, customer or subscription identity. Store credit
transactions are one row per credit, debit or expiry, with the customer, order
and company it belongs to. Customer names and emails are not read.

Amounts are exact decimals with Shopify's signs; null stays unknown. This is
extraction only: no loading, checkpoint or business models.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Literal
from zoneinfo import ZoneInfo

from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    optional_str,
    parse_decimal,
    selected_value,
)
from analytics_ingestion.shopify.shopifyql import check_day, count, every_row

if TYPE_CHECKING:
    from analytics_ingestion.shopify.client import ShopifyClient
    from analytics_ingestion.shopify.pipeline import Row

FinanceKind = Literal[
    "gift_cards", "store_credit_summaries", "store_credit_transactions", "subscriptions"
]


@dataclass(frozen=True)
class _Totals:
    """A daily ShopifyQL finance schema: amounts and counts per day, and per
    currency when ``currency`` names Shopify's currency dimension."""

    currency: str | None
    amounts: tuple[str, ...]
    counts: tuple[str, ...]

    def query(self, kind: str, day: date) -> str:
        when = day.isoformat()
        group = f"GROUP BY {self.currency} " if self.currency else ""
        order = f"day ASC, {self.currency} ASC" if self.currency else "day ASC"
        return (
            f"FROM {kind} SHOW {', '.join((*self.amounts, *self.counts))} "
            f"{group}TIMESERIES day SINCE {when} UNTIL {when} ORDER BY {order} "
        )


TOTALS: dict[str, _Totals] = {
    "gift_cards": _Totals(
        "gift_card_currency",
        (
            "starting_gift_card_balance",
            "issued_gift_card_balance",
            "sold_gift_card_balance",
            "adjusted_gift_card_value",
            "disabled_gift_card_value",
            "ending_gift_card_balance",
            "gift_card_balance_net_change",
        ),
        ("gift_cards_issued", "gift_cards_adjusted", "gift_cards_disabled"),
    ),
    "store_credit_summaries": _Totals(
        "store_credit_currency",
        (
            "starting_store_credit_balance",
            "ending_store_credit_balance",
            "store_credit_balance_net_change",
        ),
        (),
    ),
    "subscriptions": _Totals(
        None,
        (),
        ("active_subscriptions", "subscriptions_added", "subscriptions_canceled"),
    ),
}
CREDIT_AMOUNTS = (
    "credited_store_credit_value",
    "debited_store_credit_value",
    "expired_store_credit_value",
)
# ShopifyQL identity dimension: the Admin API type its number names.
CREDIT_REFERENCES = {
    "customer_id": "Customer",
    "order_id": "Order",
    "company_id": "Company",
    "company_location_id": "CompanyLocation",
}
CREDIT_GROUPS = (
    "store_credit_id",
    "second",
    "store_credit_event",
    "store_credit_source",
    "store_credit_currency",
    "store_credit_expires_at",
    *CREDIT_REFERENCES,
)
_NUMBER = re.compile(r"[0-9]+")


def finance_rows(
    client: ShopifyClient, kind: FinanceKind, day: date, zone: ZoneInfo
) -> list[Row]:
    """Read one shop-local day of a finance report as typed rows."""
    if kind == "store_credit_transactions":
        return _credit_rows(client, day, zone)
    totals = TOTALS[kind]
    found: dict[str | None, Row] = {}
    for item in every_row(client, lambda page: totals.query(kind, day) + page, kind):
        check_day(item, day, zone)
        row = _total_row(item, totals, day)
        if row is None:
            continue
        currency = row.get("currency_code")
        if currency in found:
            raise SourceError("ShopifyQL returned a report group twice")
        found[currency if isinstance(currency, str) else None] = row
    return list(found.values())


def _total_row(item: JsonObject, totals: _Totals, day: date) -> Row | None:
    """A day's totals; None for the empty group of a day without activity."""
    row: Row = {"day": day}
    for name in totals.amounts:
        row[name] = _amount(item, name)
    for name in totals.counts:
        row[name] = count(item, name)
    if totals.currency is None:
        return row
    row["currency_code"] = _text(item, totals.currency)
    if row["currency_code"] is None:
        # TIMESERIES fills a day with no activity with an empty group.
        if any(row[name] for name in (*totals.amounts, *totals.counts)):
            raise ContractError(f"Expected a currency: {totals.currency}")
        return None
    return row


def _credit_rows(client: ShopifyClient, day: date, zone: ZoneInfo) -> list[Row]:
    """Every store credit movement on ``day``, paged by transaction number."""
    when = day.isoformat()
    query = (
        f"FROM store_credit_transactions SHOW {', '.join(CREDIT_AMOUNTS)} "
        f"GROUP BY {', '.join(CREDIT_GROUPS)} SINCE {when} UNTIL {when} "
        "ORDER BY store_credit_id ASC "
    )
    found: dict[object, Row] = {}
    for item in every_row(
        client, lambda page: query + page, "store_credit_transactions"
    ):
        row = _credit_row(item, day, zone)
        if row["store_credit_id"] in found:
            raise SourceError("ShopifyQL returned a transaction twice")
        found[row["store_credit_id"]] = row
    return list(found.values())


def _credit_row(item: JsonObject, day: date, zone: ZoneInfo) -> Row:
    number = _number(item, "store_credit_id")
    if number is None:
        raise ContractError("Expected a number: store_credit_id")
    occurred = _instant(item, "second", zone)
    if occurred is None or occurred.astimezone(zone).date() != day:
        raise ContractError("ShopifyQL second is outside the selected day")
    row: Row = {
        "day": day,
        "store_credit_id": number,
        "occurred_at": occurred,
        "store_credit_event": _text(item, "store_credit_event"),
        "store_credit_source": _text(item, "store_credit_source"),
        "currency_code": _text(item, "store_credit_currency"),
        "store_credit_expires_at": _instant(item, "store_credit_expires_at", zone),
    }
    for field, kind in CREDIT_REFERENCES.items():
        value = _number(item, field)
        row[field] = None if value is None else f"gid://shopify/{kind}/{value}"
    for name in CREDIT_AMOUNTS:
        row[name] = _amount(item, name)
    return row


def _text(item: JsonObject, field: str) -> str | None:
    """A selected text dimension; Shopify's empty string is no value."""
    return optional_str(item, field) or None


def _number(item: JsonObject, field: str) -> str | None:
    """A selected identity dimension's number, or None when it has none."""
    value = selected_value(item, field)
    if value is None or value == "":
        return None
    if isinstance(value, int) and not isinstance(value, bool) and value > 0:
        return str(value)
    if isinstance(value, str) and _NUMBER.fullmatch(value):
        return value
    raise ContractError(f"Expected a number: {field}")


def _amount(item: JsonObject, field: str) -> Decimal | None:
    """A selected money metric as an exact decimal; null stays unknown."""
    value = selected_value(item, field)
    if value is None:
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        value = str(value)
    return parse_decimal(value, field)


def _instant(item: JsonObject, field: str, zone: ZoneInfo) -> datetime | None:
    """A selected timestamp in UTC; one without an offset is shop-local."""
    value = _text(item, field)
    if value is None:
        return None
    try:
        stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ContractError(f"Invalid timestamp: {field}") from None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=zone)
    return stamp.astimezone(UTC)
