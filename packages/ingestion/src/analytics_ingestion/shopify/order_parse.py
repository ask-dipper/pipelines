"""Assemble one complete Shopify order and its nested rows for dlt."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

from analytics_ingestion.shopify import order_commercial_fields as commercial
from analytics_ingestion.shopify import order_extras_fields as extras
from analytics_ingestion.shopify import order_payment_fields as payment
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    gid,
    objects,
    required_instant,
    required_int,
    required_str,
)
from analytics_ingestion.shopify.order_field import Field
from analytics_ingestion.shopify.order_model import (
    LINE_FIELDS,
    ORDER_FIELDS,
)
from analytics_ingestion.shopify.order_queries import REFUND_LIMIT
from analytics_ingestion.shopify.pipeline import Row


def _read_fields(fields: Sequence[Field], data: JsonObject) -> Row:
    row: Row = {}
    for field in fields:
        row.update(field.read(data))
    return row


@dataclass(frozen=True)
class RefundChildren:
    """Complete, paginated refund child connections from ordinary GraphQL."""

    lines: list[JsonObject]
    adjustments: list[JsonObject]
    shipping_lines: list[JsonObject]
    transactions: list[JsonObject]


@dataclass(frozen=True)
class OrderException:
    order_id: str
    updated_at: datetime
    reason: str


@dataclass(frozen=True)
class ParsedOrder:
    """A complete order observation ready to load."""

    order_id: str
    created_at: datetime
    updated_at: datetime
    content: Row  # rows without metadata, children sorted by stable ID


def _sorted(rows: list[Row], key: str) -> list[Row]:
    return sorted(rows, key=lambda row: str(row[key]))


def _child(base: Row, fields: Sequence[Field], data: JsonObject) -> Row:
    return {**base, **_read_fields(fields, data)}


def _ids(row: Row, *names: str) -> Row:
    return {name: row[name] for name in ("shop_id", "order_id", *names)}


def _positioned(
    base: Row, fields: Sequence[Field], items: Sequence[JsonObject]
) -> list[Row]:
    return [
        {**_child(base, fields, item), "position": position}
        for position, item in enumerate(items)
    ]


def _tax_rows(base: Row, value: object) -> list[Row]:
    return _positioned(base, commercial.TAX_FIELDS, objects(value, "taxLines"))


def _allocations(base: Row, value: object) -> list[Row]:
    return _positioned(
        base, commercial.ALLOCATION_FIELDS, objects(value, "discountAllocations")
    )


def _shipping(base: Row, item: JsonObject) -> Row:
    row = _child(base, commercial.SHIPPING_FIELDS, item)
    base = _ids(row, "shipping_line_id")
    return {
        **row,
        "tax_lines": _tax_rows(base, item.get("taxLines")),
        "discount_allocations": _allocations(base, item.get("discountAllocations")),
    }


def _sale(base: Row, item: JsonObject) -> Row:
    row = _child(base, commercial.SALE_FIELDS, item)
    base = _ids(row, "agreement_id", "sale_id")
    taxes = [
        {
            **_child(
                base, commercial.TAX_FIELDS, as_object(tax.get("taxLine"), "taxLines")
            ),
            "position": position,
            **_read_fields(commercial.SALE_TAX_FIELDS, tax),
        }
        for position, tax in enumerate(objects(item.get("taxes"), "sale taxes"))
    ]
    return {**row, "taxes": _sorted(taxes, "sale_tax_id")}


def _agreement(base: Row, item: JsonObject) -> Row:
    row = _child(base, commercial.AGREEMENT_FIELDS, item)
    base = _ids(row, "agreement_id")
    sales = [_sale(base, sale) for sale in objects(item.get("sales"), "sales")]
    return {**row, "sales": _sorted(sales, "sale_id")}


def _string_rows(base: Row, data: JsonObject, source: str, column: str) -> list[Row]:
    strings: list[str] = []
    for value in as_list(data.get(source), source):
        if not isinstance(value, str):
            raise ContractError(f"Expected string: {source}")
        strings.append(value)
    return [{**base, column: value} for value in sorted(strings)]


def _order_children(base: Row, data: JsonObject) -> Row:
    discounts = [
        _child(base, commercial.DISCOUNT_FIELDS, item)
        for item in objects(data.get("discountApplications"), "discountApplications")
    ]
    shipping = [
        _shipping(base, item)
        for item in objects(data.get("shippingLines"), "shippingLines")
    ]
    agreements = [
        _agreement(base, item) for item in objects(data.get("agreements"), "agreements")
    ]
    return {
        "tax_lines": _tax_rows(base, data.get("taxLines")),
        "discount_applications": sorted(
            discounts, key=lambda row: int(str(row["application_index"]))
        ),
        "shipping_lines": _sorted(shipping, "shipping_line_id"),
        "agreements": _sorted(agreements, "agreement_id"),
        "tags": _string_rows(base, data, "tags", "tag"),
        "discount_codes": _string_rows(base, data, "discountCodes", "code"),
    }


def _line_row(base: Row, data: JsonObject) -> Row:
    row = _child(base, LINE_FIELDS, data)
    base = _ids(row, "line_item_id")
    return {
        **row,
        "tax_lines": _tax_rows(base, data.get("taxLines")),
        "discount_allocations": _allocations(base, data.get("discountAllocations")),
    }


def _refund_row(base: Row, data: JsonObject, children: RefundChildren) -> Row:
    row = _child(base, payment.REFUND_FIELDS, data)
    base = _ids(row, "refund_id")
    lines = [_child(base, payment.REFUND_LINE_FIELDS, item) for item in children.lines]
    adjustments = [
        _child(base, payment.REFUND_ADJUSTMENT_FIELDS, item)
        for item in children.adjustments
    ]
    shipping = [
        _child(base, payment.REFUND_SHIPPING_FIELDS, item)
        for item in children.shipping_lines
    ]
    transactions = [
        {
            **base,
            "transaction_id": gid(
                item.get("id"), "OrderTransaction", "refund transaction"
            ),
        }
        for item in children.transactions
    ]
    duties = objects(data.get("duties"), "refund duties")
    return {
        **row,
        "transactions": _sorted(transactions, "transaction_id"),
        "duties": _positioned(base, payment.REFUND_DUTY_FIELDS, duties),
        "lines": _sorted(lines, "refund_line_item_id"),
        "adjustments": _sorted(adjustments, "adjustment_id"),
        "shipping_lines": _sorted(shipping, "refund_shipping_line_id"),
    }


def order_identity(data: JsonObject) -> tuple[str, datetime, datetime]:
    """Control fields; failures here invalidate the whole retained observation."""
    return (
        gid(data.get("id"), "Order", "order.id"),
        required_instant(data, "createdAt"),
        required_instant(data, "updatedAt"),
    )


def parse_order(
    shop_id: str,
    data: JsonObject,
    lines: Sequence[JsonObject],
    refund_children: Mapping[str, RefundChildren],
) -> ParsedOrder | OrderException:
    """Parse one complete order or explain why it cannot replace prior data."""
    order_id, created_at, updated_at = order_identity(data)
    try:
        count = data.get("transactionsCount")
        transactions = objects(data.get("transactions"), "transactions")
        if count is None:
            return OrderException(order_id, updated_at, "transactions_count_missing")
        count_data = as_object(count, "transactionsCount")
        precision = required_str(count_data, "precision")
        expected = required_int(count_data, "count")
        if precision != "EXACT" or expected != len(transactions):
            return OrderException(order_id, updated_at, "transactions_unverified")
        refunds = objects(data.get("refunds"), "refunds")
        if len(refunds) >= REFUND_LIMIT:
            return OrderException(order_id, updated_at, "refunds_at_limit")
        base: Row = {"shop_id": shop_id, "order_id": order_id}
        refund_rows: list[Row] = []
        for refund in refunds:
            refund_id = gid(refund.get("id"), "Refund", "refund.id")
            children = refund_children.get(refund_id)
            if children is None:
                return OrderException(order_id, updated_at, "refund_children_missing")
            refund_rows.append(_refund_row(base, refund, children))
        line_rows = [_line_row(base, line) for line in lines]
        transaction_rows = [
            _child(base, payment.TRANSACTION_FIELDS, item) for item in transactions
        ]
        for rows, key in (
            (line_rows, "line_item_id"),
            (refund_rows, "refund_id"),
            (transaction_rows, "transaction_id"),
        ):
            if len({row[key] for row in rows}) != len(rows):
                return OrderException(order_id, updated_at, f"duplicate_{key}")
        content: Row = {
            **base,
            **_read_fields(ORDER_FIELDS, data),
            "transactions_count": expected,
            "transactions_count_precision": precision,
            "lines": _sorted(line_rows, "line_item_id"),
            "refunds": _sorted(refund_rows, "refund_id"),
            "transactions": _sorted(transaction_rows, "transaction_id"),
            **_order_children(base, data),
            **extras.extras_content(base, data),
        }
    except ContractError as error:
        return OrderException(order_id, updated_at, f"contract: {error}")
    return ParsedOrder(order_id, created_at, updated_at, content)
