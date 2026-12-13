"""Refunds, their child rows and payment transactions for Shopify orders."""

from __future__ import annotations

from analytics_ingestion.shopify import columns
from analytics_ingestion.shopify import order_field as field
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
)
from analytics_ingestion.shopify.order_field import POSITION_DESCRIPTION
from analytics_ingestion.shopify.pipeline import Column

REFUND_FIELDS = [
    field.gid("refund_id", "Refund", "refund.id", "Shopify global ID of the refund."),
    field.instant("created_at", "createdAt", "UTC instant the refund was created."),
    field.instant(
        "updated_at",
        "updatedAt",
        "UTC instant Shopify last changed the refund.",
        required=True,
    ),
    field.money(
        "total_refunded", "totalRefundedSet", "Total amount refunded by this refund."
    ),
    field.string("note", "note", "Staff note on the refund."),
    field.reference(
        "return_id",
        "return",
        "Return",
        "Shopify global ID of the return the refund settles; null when unrelated.",
    ),
    field.instant(
        "processed_at", "processedAt", "UTC instant the refund was processed."
    ),
]


def _refund_line_id(data: JsonObject) -> str:
    if data.get("id") is None:
        raise ContractError("Refund line without ID cannot be keyed")
    return gid(data.get("id"), "RefundLineItem", "id")


REFUND_LINE_FIELDS = [
    field.value(
        columns.text(
            "refund_line_item_id",
            "Shopify global ID of the refund line.",
            nullable=False,
        ),
        _refund_line_id,
    ),
    field.value(
        columns.text(
            "line_item_id",
            "Shopify global ID of the refunded order line.",
            nullable=False,
        ),
        lambda data: gid(
            as_object(data.get("lineItem"), "lineItem").get("id"),
            "LineItem",
            "refundLineItem.lineItem",
        ),
    ),
    field.integer("quantity", "quantity", "Units of the order line refunded."),
    field.money("subtotal", "subtotalSet", "Refunded line amount before tax."),
    field.money("total_tax", "totalTaxSet", "Tax refunded on the line."),
]

REFUND_ADJUSTMENT_FIELDS = [
    field.gid(
        "adjustment_id",
        "OrderAdjustment",
        "adjustment.id",
        "Shopify global ID of the order adjustment.",
    ),
    field.money(
        "amount",
        "amountSet",
        "Adjustment amount, signed as Shopify reports it.",
    ),
    field.money(
        "tax_amount",
        "taxAmountSet",
        "Tax on the adjustment, signed as Shopify reports it.",
    ),
    field.string(
        "reason",
        "reason",
        "Shopify adjustment reason, such as REFUND_DISCREPANCY.",
    ),
]

REFUND_SHIPPING_FIELDS = [
    field.gid(
        "refund_shipping_line_id",
        "RefundShippingLine",
        "refundShippingLine.id",
        "Shopify global ID of the refunded shipping line.",
    ),
    field.money(
        "subtotal_amount", "subtotalAmountSet", "Shipping amount refunded before tax."
    ),
    field.money("tax_amount", "taxAmountSet", "Tax refunded on shipping."),
    field.reference(
        "shipping_line_id",
        "shippingLine",
        "ShippingLine",
        "Shopify global ID of the original shipping line.",
    ),
]

REFUND_DUTY_FIELDS = [
    field.reference(
        "duty_id",
        "originalDuty",
        "Duty",
        "Shopify global ID of the original duty; null if it is unavailable.",
    ),
    field.given(Column("position", "bigint", True, description=POSITION_DESCRIPTION)),
    field.money("amount", "amountSet", "Duty amount refunded."),
]

TRANSACTION_FIELDS = [
    field.gid(
        "transaction_id",
        "OrderTransaction",
        "transaction.id",
        "Shopify global ID of the order transaction.",
    ),
    field.reference(
        "parent_transaction_id",
        "parentTransaction",
        "OrderTransaction",
        "Transaction this one captures, voids or refunds; null for originals.",
    ),
    field.instant(
        "created_at",
        "createdAt",
        "UTC instant the transaction was created.",
        required=True,
    ),
    field.instant(
        "processed_at", "processedAt", "UTC instant the gateway processed it."
    ),
    field.string(
        "kind",
        "kind",
        "Transaction kind, such as AUTHORIZATION, CAPTURE, SALE or REFUND.",
        required=True,
    ),
    field.string(
        "status",
        "status",
        "Transaction status, such as SUCCESS, PENDING or FAILURE.",
        required=True,
    ),
    field.string("gateway", "gateway", "Payment gateway that handled the transaction."),
    field.boolean("test", "test", "Whether the transaction is a test transaction."),
    field.string(
        "error_code",
        "errorCode",
        "Gateway error code; null for transactions without an error.",
    ),
    field.money("amount", "amountSet", "Transaction amount."),
]
