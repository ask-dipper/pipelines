"""Taxes, shipping, discounts and sales agreements for Shopify orders."""

from __future__ import annotations

from decimal import Decimal

from analytics_ingestion.shopify import columns
from analytics_ingestion.shopify import order_field as field
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    optional_object,
    parse_decimal,
    required_int,
    required_str,
    selected_value,
)
from analytics_ingestion.shopify.order_field import POSITION_DESCRIPTION, Field
from analytics_ingestion.shopify.pipeline import Column, Row

POSITION = field.given(
    Column("position", "bigint", False, description=POSITION_DESCRIPTION)
)

TAX_FIELDS = [
    POSITION,
    field.string(
        "title", "title", "Tax name, such as a state or VAT tax.", required=True
    ),
    field.value(
        columns.decimal(
            "rate", "Tax rate as a fraction, such as 0.06 for 6%.", nullable=True
        ),
        lambda data: _number(data, "rate"),
    ),
    field.boolean(
        "channel_liable",
        "channelLiable",
        "Whether the sales channel, not the merchant, remits the tax.",
        required=False,
    ),
    field.money("price", "priceSet", "Tax amount."),
]

ALLOCATION_FIELDS = [
    POSITION,
    field.value(
        columns.integer(
            "application_index",
            "Index of the order discount application that produced the allocation.",
            nullable=False,
        ),
        lambda data: required_int(
            as_object(data.get("discountApplication"), "discountApplication"),
            "index",
        ),
    ),
    field.money(
        "allocated_amount",
        "allocatedAmountSet",
        "Discount amount allocated to the owning line.",
    ),
]

SHIPPING_FIELDS = [
    field.gid(
        "shipping_line_id",
        "ShippingLine",
        "shipping line id",
        "Shopify global ID of the shipping line.",
    ),
    field.string(
        "title", "title", "Shipping method title shown to the customer.", required=True
    ),
    field.string("code", "code", "Shipping rate code."),
    field.string("source", "source", "Rate provider, such as shopify or a carrier."),
    field.boolean(
        "is_removed",
        "isRemoved",
        "Whether the shipping line was removed after the order was placed.",
    ),
    field.money(
        "original_price", "originalPriceSet", "Shipping price before discounts."
    ),
    field.money(
        "discounted_price",
        "discountedPriceSet",
        "Shipping price after discounts at order creation.",
    ),
    field.money(
        "current_discounted_price",
        "currentDiscountedPriceSet",
        "Shipping price after discounts and later edits.",
    ),
]


def _number(data: JsonObject, key: str) -> Decimal | None:
    value = selected_value(data, key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ContractError(f"Expected numeric value: {key}")
    return parse_decimal(format(Decimal(str(value)), "f"), key)


def _discount_value(item: JsonObject) -> Row:
    value = as_object(item.get("value"), "discount value")
    value_type = required_str(value, "__typename")
    if value_type not in {"MoneyV2", "PricingPercentageValue"}:
        raise ContractError("Unknown discount value type")
    money = value_type == "MoneyV2"
    return {
        "value_type": value_type,
        "value_amount": parse_decimal(value.get("amount"), "discount value")
        if money
        else None,
        "value_currency": required_str(value, "currencyCode") if money else None,
        "value_percentage": None if money else _number(value, "percentage"),
    }


DISCOUNT_FIELDS = [
    field.integer(
        "application_index",
        "index",
        "Order-scoped index that discount allocations refer to.",
    ),
    field.string(
        "type",
        "__typename",
        "Discount application type, such as DiscountCodeApplication.",
        required=True,
    ),
    field.string(
        "allocation_method",
        "allocationMethod",
        "How the value is spread: ACROSS, EACH or ONE.",
        required=True,
    ),
    field.string(
        "target_selection",
        "targetSelection",
        "Which lines qualify: ALL, ENTITLED or EXPLICIT.",
        required=True,
    ),
    field.string(
        "target_type",
        "targetType",
        "What the discount targets: LINE_ITEM or SHIPPING_LINE.",
        required=True,
    ),
    field.when(
        {"DiscountCodeApplication"},
        field.string(
            "code",
            "code",
            "Discount code entered; null for other types.",
            required=True,
        ),
    ),
    field.when(
        {
            "ManualDiscountApplication",
            "AutomaticDiscountApplication",
            "ScriptDiscountApplication",
        },
        field.string("title", "title", "Discount title; null for discount codes."),
    ),
    field.when(
        {"ManualDiscountApplication"},
        field.string(
            "description",
            "description",
            "Staff description of a manual discount; null for other types.",
        ),
    ),
    Field(
        (
            columns.text(
                "value_type",
                "MoneyV2 for a fixed amount, PricingPercentageValue for a percent.",
                False,
            ),
            Column(
                "value_amount",
                "decimal",
                True,
                description="Fixed discount amount; null for percentage discounts.",
            ),
            columns.text(
                "value_currency",
                "Currency of value_amount; null for percentage discounts.",
            ),
            Column(
                "value_percentage",
                "decimal",
                True,
                description="Percentage, such as 10 for 10%; null for fixed amounts.",
            ),
        ),
        _discount_value,
    ),
]


def _source_id(data: JsonObject) -> str:
    """Interfaces can use concrete or interface GID types; validate the GID."""
    value = required_str(data, "id")
    parts = value.split("/")
    if len(parts) != 5:
        raise ContractError("Expected Shopify ID: id")
    return gid(value, parts[3], "id")


AGREEMENT_FIELDS = [
    field.value(
        columns.text(
            "agreement_id", "Shopify global ID of the sales agreement.", nullable=False
        ),
        _source_id,
    ),
    field.string(
        "type",
        "__typename",
        "Agreement type, such as OrderAgreement, RefundAgreement or ReturnAgreement.",
        required=True,
    ),
    field.instant(
        "happened_at",
        "happenedAt",
        "UTC instant the agreement took effect.",
        required=True,
    ),
    field.string(
        "reason",
        "reason",
        "Why the agreement happened, such as ORDER, EDIT_ORDER or REFUND.",
        required=True,
    ),
    field.when(
        {"RefundAgreement"},
        field.reference(
            "refund_id",
            "refund",
            "Refund",
            "Refund behind a refund agreement; null for other types.",
        ),
    ),
    field.when(
        {"ReturnAgreement"},
        field.reference(
            "return_id",
            "return",
            "Return",
            "Return behind a return agreement; null for other types.",
        ),
    ),
]


def _fees(item: JsonObject) -> Row:
    kind = required_str(item, "__typename")
    fee = optional_object(item, "fee") if kind == "FeeSale" else None
    extra = (
        optional_object(item, "additionalFee") if kind == "AdditionalFeeSale" else None
    )
    return {
        "additional_fee_id": None if extra is None else _source_id(extra),
        "fee_id": None if fee is None else _source_id(fee),
        "fee_type": None if fee is None else required_str(fee, "__typename"),
        "additional_fee_name": None if extra is None else required_str(extra, "name"),
        **field.money_values(
            "additional_fee_price",
            None if extra is None else field.money_bag(extra, "price"),
        ),
    }


SALE_FIELDS = [
    field.value(
        columns.text("sale_id", "Shopify global ID of the sale.", nullable=False),
        _source_id,
    ),
    field.string(
        "type",
        "__typename",
        "Sale type, such as ProductSale, ShippingLineSale or DutySale.",
        required=True,
    ),
    field.string(
        "action_type",
        "actionType",
        "What the sale records: ORDER, RETURN, UPDATE or UNKNOWN.",
        required=True,
    ),
    field.string(
        "line_type",
        "lineType",
        "Kind of line sold, such as PRODUCT, SHIPPING, DUTY or TIP.",
        required=True,
    ),
    field.value(
        columns.integer(
            "quantity",
            "Signed units; negative for returns. Null when the sale has no quantity.",
            nullable=True,
        ),
        lambda data: (
            None
            if selected_value(data, "quantity") is None
            else required_int(data, "quantity")
        ),
    ),
    field.when(
        {"ProductSale", "GiftCardSale", "TipSale"},
        field.reference(
            "line_item_id",
            "lineItem",
            "LineItem",
            "Order line of a product, gift card or tip sale; null for other types.",
        ),
    ),
    field.when(
        {"ShippingLineSale"},
        field.reference(
            "shipping_line_id",
            "shippingLine",
            "ShippingLine",
            "Shipping line of a shipping sale; null for other types.",
        ),
    ),
    field.when(
        {"DutySale"},
        field.reference(
            "duty_id", "duty", "Duty", "Duty of a duty sale; null for other types."
        ),
    ),
    Field(
        (
            columns.text(
                "additional_fee_id",
                "Additional fee of an additional-fee sale; null for other types.",
            ),
            columns.text(
                "fee_id", "Fee of a fee sale, such as a return fee; null otherwise."
            ),
            columns.text(
                "fee_type", "Fee type of a fee sale, such as ReturnFee; null otherwise."
            ),
            columns.text(
                "additional_fee_name",
                "Name of the additional fee; null for other types.",
            ),
            *field.money_columns(
                "additional_fee_price",
                True,
                "Additional fee price; null for other types.",
            ),
        ),
        _fees,
    ),
    field.money(
        "total_amount", "totalAmount", "Sale total, signed; includes tax and discounts."
    ),
    field.money("total_tax_amount", "totalTaxAmount", "Tax on the sale, signed."),
    field.money(
        "total_discount_amount_before_taxes",
        "totalDiscountAmountBeforeTaxes",
        "Discounts on the sale before tax, signed.",
    ),
    field.money(
        "total_discount_amount_after_taxes",
        "totalDiscountAmountAfterTaxes",
        "Discounts on the sale after tax, signed.",
    ),
]

SALE_TAX_FIELDS = [
    field.value(
        columns.text(
            "sale_tax_id", "Shopify global ID of the sale tax.", nullable=False
        ),
        _source_id,
    ),
    field.money("amount", "amount", "Tax amount charged on the sale, signed."),
]
