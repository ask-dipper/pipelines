"""Raw order contract: typed parsing of source objects into destination rows.

Core physical tables (dlt nests child lists under the ``orders`` root):

=================================  =========================================
Logical table                      Physical table
=================================  =========================================
orders                             ``orders``
order_lines                        ``orders__lines``
refunds                            ``orders__refunds``
refund_lines                       ``orders__refunds__lines``
refund_adjustments                 ``orders__refunds__adjustments``
refund_shipping_lines              ``orders__refunds__shipping_lines``
order_transactions                 ``orders__transactions``
=================================  =========================================

Each table is a list of ``Field`` entries that declare its columns and parse
its rows, so a column cannot be declared without being filled or filled
without being declared.

Every row carries the shop ID and explicit ancestor IDs; consumers never need
dlt's internal ``_dlt_*`` keys. Amounts are exact ``Decimal`` values stored as
DECIMAL(38, 9); retained source files keep Shopify's original text.
Commercial children are declared in ``NESTED_TABLES`` beside these.
"""

from __future__ import annotations

from collections.abc import Sequence
from decimal import Decimal

from analytics_ingestion.shopify import columns, retail_location
from analytics_ingestion.shopify import order_extras_fields as extras
from analytics_ingestion.shopify import order_field as field
from analytics_ingestion.shopify.columns import Tables, nested
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    optional_object,
    optional_str,
    parse_decimal,
    required_int,
    required_str,
    selected_value,
)
from analytics_ingestion.shopify.order_field import Field
from analytics_ingestion.shopify.pipeline import Column, Row

ANCESTOR_DESCRIPTIONS = {
    "shop_id": "Shopify global ID of the shop the row was read from.",
    "order_id": "Shopify global ID of the order.",
    "line_item_id": "Shopify global ID of the order line that owns this row.",
    "refund_id": "Shopify global ID of the refund that owns this row.",
    "shipping_line_id": "Shopify global ID of the shipping line that owns this row.",
    "agreement_id": "Shopify global ID of the sales agreement that owns this row.",
    "sale_id": "Shopify global ID of the sale that owns this row.",
    "transaction_id": "Shopify global ID of the order transaction.",
}


def _ancestors(*names: str) -> list[Column]:
    return [
        columns.text(name, ANCESTOR_DESCRIPTIONS[name], False)
        for name in ("shop_id", "order_id", *names)
    ]


def _columns(fields: Sequence[Field]) -> list[Column]:
    return [column for spec in fields for column in spec.columns]


ADDRESS_NAMES = {
    "firstName": ("first_name", "First name"),
    "lastName": ("last_name", "Last name"),
    "company": ("company", "Company name"),
    "address1": ("address1", "First street line"),
    "address2": ("address2", "Second street line"),
    "city": ("city", "City"),
    "province": ("province", "Province or state name"),
    "provinceCode": ("province_code", "Province or state code"),
    "zip": ("zip", "Postal code"),
    "country": ("country", "Country name"),
    "countryCodeV2": ("country_code", "ISO 3166-1 alpha-2 country code"),
    "phone": ("phone", "Phone number"),
}


def _address(kind: str, key: str) -> Field:
    def read(data: JsonObject) -> Row:
        address = optional_object(data, key)
        return {
            f"{kind}_address_{name}": (
                None if address is None else optional_str(address, source)
            )
            for source, (name, _) in ADDRESS_NAMES.items()
        }

    return Field(
        tuple(
            columns.text(
                f"{kind}_address_{name}",
                f"{label} of the order's {kind} address; null without an address.",
            )
            for name, label in ADDRESS_NAMES.values()
        ),
        read,
    )


ORDER_FIELDS = [
    field.string(
        "name", "name", "Order name shown in Shopify, such as #1001.", required=True
    ),
    field.instant(
        "created_at",
        "createdAt",
        "UTC instant Shopify created the order.",
        required=True,
    ),
    field.instant(
        "updated_at",
        "updatedAt",
        "UTC instant Shopify last changed the order; the merge keeps the newest.",
        required=True,
    ),
    field.instant(
        "processed_at",
        "processedAt",
        "UTC instant the order was processed; imports can predate creation.",
        required=True,
    ),
    field.boolean("test", "test", "Whether Shopify marks the order as a test order."),
    field.string(
        "source_name",
        "sourceName",
        "Channel or app that created the order, such as web, pos or an app ID.",
    ),
    field.string(
        "cancel_reason",
        "cancelReason",
        "Shopify cancellation reason code; null unless cancelled.",
    ),
    field.instant(
        "cancelled_at",
        "cancelledAt",
        "UTC instant the order was cancelled; null unless cancelled.",
    ),
    field.instant(
        "closed_at", "closedAt", "UTC instant the order was closed; null while open."
    ),
    field.reference(
        "customer_id",
        "customer",
        "Customer",
        "Shopify global ID of the order's customer; null for guest orders.",
    ),
    field.string(
        "display_financial_status",
        "displayFinancialStatus",
        "Shopify financial status label, such as PAID or PARTIALLY_REFUNDED.",
    ),
    field.string(
        "display_fulfillment_status",
        "displayFulfillmentStatus",
        "Shopify fulfillment status label, such as FULFILLED or UNFULFILLED.",
        required=True,
    ),
    field.string(
        "currency_code",
        "currencyCode",
        "Shop currency code of the order's shop amounts.",
        required=True,
    ),
    field.string(
        "presentment_currency_code",
        "presentmentCurrencyCode",
        "Currency the customer saw and paid in.",
        required=True,
    ),
    field.money(
        "total_price",
        "totalPriceSet",
        "Original order total including tax and shipping.",
    ),
    field.money(
        "current_total_price",
        "currentTotalPriceSet",
        "Order total after edits, refunds and removals.",
    ),
    field.money(
        "subtotal_price",
        "subtotalPriceSet",
        "Original line subtotal after discounts, before shipping and tax.",
        required=False,
    ),
    field.money(
        "current_subtotal_price",
        "currentSubtotalPriceSet",
        "Line subtotal after edits, refunds and removals.",
    ),
    field.money(
        "total_discounts",
        "totalDiscountsSet",
        "Total discounts applied to the original order; null when absent.",
        required=False,
    ),
    field.money(
        "current_total_tax",
        "currentTotalTaxSet",
        "Tax after edits, refunds and removals.",
    ),
    field.money(
        "total_refunded", "totalRefundedSet", "Total amount refunded to the customer."
    ),
    field.given(
        Column(
            "transactions_count",
            "bigint",
            False,
            description="Shopify's exact count of the order's transactions.",
        ),
        columns.text(
            "transactions_count_precision",
            "Precision of transactions_count; loaded orders are always EXACT.",
            False,
        ),
    ),
    *field.additive(
        field.string(
            "email", "email", "Contact email on the order. Restricted personal data."
        ),
        field.string(
            "phone", "phone", "Contact phone on the order. Restricted personal data."
        ),
        field.boolean(
            "taxes_included",
            "taxesIncluded",
            "Whether line prices include tax.",
        ),
        field.money(
            "original_total_price",
            "originalTotalPriceSet",
            "Order total at creation, before any edits.",
        ),
        field.money("total_tax", "totalTaxSet", "Original total tax on the order."),
        field.money(
            "total_shipping_price",
            "totalShippingPriceSet",
            "Original shipping charges after shipping discounts.",
        ),
        _address("billing", "billingAddress"),
        _address("shipping", "shippingAddress"),
        Field(retail_location.COLUMNS, retail_location.read),
    ),
]

LINE_FIELDS = [
    field.gid(
        "line_item_id",
        "LineItem",
        "lineItem.id",
        "Shopify global ID of the order line.",
    ),
    field.string(
        "sku", "sku", "Variant SKU at purchase; null when the variant has none."
    ),
    field.string(
        "name",
        "name",
        "Product and variant name at purchase, as Shopify displays the line.",
        required=True,
    ),
    field.integer("quantity", "quantity", "Units originally ordered on the line."),
    field.integer(
        "current_quantity",
        "currentQuantity",
        "Units remaining after edits and removals.",
    ),
    field.money(
        "original_unit_price",
        "originalUnitPriceSet",
        "Unit price before discounts.",
    ),
    field.money(
        "discounted_total",
        "discountedTotalSet",
        "Line total after line-level discounts, before order-level allocations.",
    ),
    field.reference(
        "product_id",
        "product",
        "Product",
        "Shopify global ID of the product; null if it was deleted or is custom.",
    ),
    field.reference(
        "variant_id",
        "variant",
        "ProductVariant",
        "Shopify global ID of the variant; null if it was deleted or is custom.",
    ),
    *field.additive(
        field.integer(
            "unfulfilled_quantity",
            "unfulfilledQuantity",
            "Units on the line not yet fulfilled.",
        ),
        field.integer(
            "non_fulfillable_quantity",
            "nonFulfillableQuantity",
            "Units on the line that cannot be fulfilled.",
        ),
        field.boolean(
            "requires_shipping",
            "requiresShipping",
            "Whether the line requires shipping.",
        ),
        field.string("title", "title", "Product title at purchase.", required=True),
        field.string("variant_title", "variantTitle", "Variant title at purchase."),
        field.boolean(
            "is_gift_card", "isGiftCard", "Whether the line sells a gift card."
        ),
    ),
]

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

POSITION_DESCRIPTION = (
    "Zero-based position in the owning source list; not a durable source ID."
)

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

ORDER_COLUMNS = [*_ancestors(), *_columns(ORDER_FIELDS), *extras.ORDER_COLUMNS]
TAX_COLUMNS = _columns(TAX_FIELDS)
ALLOCATION_COLUMNS = _columns(ALLOCATION_FIELDS)

# Nested path (relative to the orders root) -> columns. Order defines the
# physical table names ``orders__<path joined by __>``.
NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("lines",): [*_ancestors(), *_columns(LINE_FIELDS)],
    ("refunds",): [*_ancestors(), *_columns(REFUND_FIELDS)],
    ("refunds", "lines"): [*_ancestors("refund_id"), *_columns(REFUND_LINE_FIELDS)],
    ("refunds", "adjustments"): [
        *_ancestors("refund_id"),
        *_columns(REFUND_ADJUSTMENT_FIELDS),
    ],
    ("refunds", "shipping_lines"): [
        *_ancestors("refund_id"),
        *_columns(REFUND_SHIPPING_FIELDS),
    ],
    ("transactions",): [*_ancestors(), *_columns(TRANSACTION_FIELDS)],
    ("tags",): [
        *_ancestors(),
        columns.text("tag", "Order tag as entered in Shopify.", False),
    ],
    ("discount_codes",): [
        *_ancestors(),
        columns.text("code", "Discount code applied to the order.", False),
    ],
    ("discount_applications",): [*_ancestors(), *_columns(DISCOUNT_FIELDS)],
    ("tax_lines",): [*_ancestors(), *TAX_COLUMNS],
    ("lines", "tax_lines"): [*_ancestors("line_item_id"), *TAX_COLUMNS],
    ("lines", "discount_allocations"): [
        *_ancestors("line_item_id"),
        *ALLOCATION_COLUMNS,
    ],
    ("shipping_lines",): [*_ancestors(), *_columns(SHIPPING_FIELDS)],
    ("shipping_lines", "tax_lines"): [*_ancestors("shipping_line_id"), *TAX_COLUMNS],
    ("shipping_lines", "discount_allocations"): [
        *_ancestors("shipping_line_id"),
        *ALLOCATION_COLUMNS,
    ],
    ("agreements",): [*_ancestors(), *_columns(AGREEMENT_FIELDS)],
    ("agreements", "sales"): [*_ancestors("agreement_id"), *_columns(SALE_FIELDS)],
    ("agreements", "sales", "taxes"): [
        *_ancestors("agreement_id", "sale_id"),
        *_columns(SALE_TAX_FIELDS),
        *TAX_COLUMNS,
    ],
    ("refunds", "transactions"): [*_ancestors("refund_id", "transaction_id")],
    ("refunds", "duties"): [*_ancestors("refund_id"), *_columns(REFUND_DUTY_FIELDS)],
    **extras.NESTED_TABLES,
}
ROOT_TABLE = "orders"
IDS_TABLE = "order_ids"
ID_COLUMNS = _ancestors()

TABLES: Tables = {
    ROOT_TABLE: ORDER_COLUMNS,
    **nested(ROOT_TABLE, NESTED_TABLES),
    IDS_TABLE: ID_COLUMNS,
}

# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    ROOT_TABLE: "One row per (shop_id, order_id): the order as last read.",
    "orders__lines": "One row per order line, replaced with its parent order.",
    "orders__refunds": "One row per refund, replaced with its parent order.",
    "orders__refunds__lines": "One row per refunded order line within a refund.",
    "orders__refunds__adjustments": "One row per order adjustment within a refund.",
    "orders__refunds__shipping_lines": "One row per refunded shipping line.",
    "orders__refunds__transactions": (
        "One row per (refund, transaction): links a refund to its refund "
        "transactions in orders__transactions."
    ),
    "orders__refunds__duties": "One row per refunded duty, by position.",
    "orders__transactions": (
        "One row per order transaction, of every kind and status, replaced "
        "with its parent order."
    ),
    "orders__tags": "One row per order tag.",
    "orders__discount_codes": "One row per order discount code.",
    "orders__discount_applications": (
        "One row per discount application, keyed by its order-scoped index."
    ),
    "orders__tax_lines": "One row per order-level tax line, by position.",
    "orders__lines__tax_lines": "One row per tax line on an order line, by position.",
    "orders__lines__discount_allocations": (
        "One row per discount allocated to an order line, by position."
    ),
    "orders__shipping_lines": ("One row per shipping line, including removed ones."),
    "orders__shipping_lines__tax_lines": (
        "One row per tax line on a shipping line, by position."
    ),
    "orders__shipping_lines__discount_allocations": (
        "One row per discount allocated to a shipping line, by position."
    ),
    "orders__agreements": (
        "One row per sales agreement: the order, an edit, a refund or a return."
    ),
    "orders__agreements__sales": "One row per sale recorded by an agreement.",
    "orders__agreements__sales__taxes": "One row per tax charged on a sale.",
    IDS_TABLE: "One row per order Shopify has now; replaced by each load.",
    **extras.TABLE_DESCRIPTIONS,
}
