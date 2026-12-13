"""Raw-shaped Shopify order rows for the commercial staging tests: one order
of shop-1 with its lines, shipping lines and agreements. The raw relations
copy the names and storage types ingestion declares
(``packages/ingestion/.../shopify/order_model.py``)."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

MONEY = "decimal(38,9)"
Column = tuple[str, str]
Row = dict[str, object]
# Each raw table as (columns, rows).
Tables = dict[str, tuple[list[Column], list[Row]]]
KEY_COLS: list[Column] = [("shop_id", "varchar"), ("order_id", "varchar")]
TAX_COLS: list[Column] = [
    ("title", "varchar"),
    ("rate", MONEY),
    ("channel_liable", "boolean"),
]


def money_cols(prefix: str) -> list[Column]:
    return [
        (f"{prefix}_shop_amount", MONEY),
        (f"{prefix}_shop_currency", "varchar"),
        (f"{prefix}_presentment_amount", MONEY),
        (f"{prefix}_presentment_currency", "varchar"),
    ]


def money(prefix: str, shop: str | None, presentment: str | None) -> Row:
    """A money bag in USD shop currency and CAD presentment currency."""
    return {
        f"{prefix}_shop_amount": None if shop is None else Decimal(shop),
        f"{prefix}_shop_currency": "USD",
        f"{prefix}_presentment_amount": None
        if presentment is None
        else Decimal(presentment),
        f"{prefix}_presentment_currency": "CAD",
    }


def at(day: int, hour: int) -> datetime:
    """A Pacific-time instant; staging must store its UTC equivalent."""
    return datetime(2026, 7, day, hour, tzinfo=timezone(timedelta(hours=-7)))


def cols(*groups: list[Column]) -> list[Column]:
    return [column for group in groups for column in group]


def row(**values: object) -> Row:
    return {"shop_id": "shop-1", "order_id": "order-1", **values}


def sale_money(total: tuple[str, str], tax: tuple[str, str] = ("0", "0")) -> Row:
    return {
        **money("total_amount", *total),
        **money("total_tax_amount", *tax),
        **money("total_discount_amount_before_taxes", "0.000000000", "0.000000000"),
        **money("total_discount_amount_after_taxes", "0.000000000", "0.000000000"),
    }


def order_tables() -> Tables:
    """The order, its lines and its shipping lines."""
    line_1 = row(
        line_item_id="line-1",
        sku="SKU-1",
        name="Tee",
        title="Tee",
        variant_title="Blue / M",
        product_id="prod-1",
        variant_id="var-1",
        is_gift_card=False,
        quantity=2,
        current_quantity=1,
        **money("original_unit_price", "50.000000000", "67.500000000"),
        **money("discounted_total", "100.000000000", "135.000000000"),
    )
    line_2 = row(
        line_item_id="line-2",
        sku="SKU-GC",
        name="Gift card",
        title="Gift card",
        variant_title=None,
        product_id=None,
        variant_id=None,
        is_gift_card=True,
        quantity=1,
        current_quantity=1,
        **money("original_unit_price", "25.000000000", "33.750000000"),
        **money("discounted_total", "25.000000000", "33.750000000"),
    )
    shipping_1 = row(
        shipping_line_id="ship-1",
        title="Standard",
        code="STANDARD",
        source="shopify",
        is_removed=False,
        **money("original_price", "10.000000000", "13.500000000"),
        **money("discounted_price", "0.000000000", "0.000000000"),
        **money("current_discounted_price", "0.000000000", "0.000000000"),
    )
    shipping_2 = row(
        shipping_line_id="ship-2",
        title="Express",
        code=None,
        source=None,
        is_removed=True,
        **money("original_price", "20.000000000", "27.000000000"),
        **money("discounted_price", "20.000000000", "27.000000000"),
        **money("current_discounted_price", "0.000000000", "0.000000000"),
    )
    return {
        "orders": (
            [
                *KEY_COLS,
                ("currency_code", "varchar"),
                ("presentment_currency_code", "varchar"),
            ],
            [
                {
                    "shop_id": "shop-1",
                    "order_id": "order-1",
                    "currency_code": "USD",
                    "presentment_currency_code": "CAD",
                }
            ],
        ),
        "orders__lines": (
            cols(
                KEY_COLS,
                [
                    ("line_item_id", "varchar"),
                    ("sku", "varchar"),
                    ("name", "varchar"),
                    ("title", "varchar"),
                    ("variant_title", "varchar"),
                    ("product_id", "varchar"),
                    ("variant_id", "varchar"),
                    ("is_gift_card", "boolean"),
                    ("quantity", "decimal(19, 0)"),
                    ("current_quantity", "decimal(19, 0)"),
                    ("unfulfilled_quantity", "decimal(19, 0)"),
                    ("non_fulfillable_quantity", "decimal(19, 0)"),
                    ("requires_shipping", "boolean"),
                ],
                money_cols("original_unit_price"),
                money_cols("discounted_total"),
            ),
            [line_1, line_2],
        ),
        "orders__shipping_lines": (
            cols(
                KEY_COLS,
                [
                    ("shipping_line_id", "varchar"),
                    ("title", "varchar"),
                    ("code", "varchar"),
                    ("source", "varchar"),
                    ("is_removed", "boolean"),
                ],
                money_cols("original_price"),
                money_cols("discounted_price"),
                money_cols("current_discounted_price"),
            ),
            [shipping_1, shipping_2],
        ),
    }


def agreement_tables() -> Tables:
    """A refund agreement and a return agreement, with their sales and taxes."""
    agreement_sale_money = cols(
        money_cols("total_amount"),
        money_cols("total_tax_amount"),
        money_cols("total_discount_amount_before_taxes"),
        money_cols("total_discount_amount_after_taxes"),
    )
    agreement_refund = row(
        agreement_id="agr-1",
        type="RefundAgreement",
        happened_at=at(2, 9),
        reason="refund",
        refund_id="refund-1",
        return_id=None,
    )
    agreement_return = row(
        agreement_id="agr-2",
        type="ReturnAgreement",
        happened_at=at(2, 10),
        reason="return",
        refund_id=None,
        return_id="return-1",
    )
    sale_product = row(
        agreement_id="agr-1",
        sale_id="sale-1",
        type="ProductSale",
        action_type=" return ",
        line_type="product",
        quantity=-1,
        line_item_id="line-1",
        shipping_line_id=None,
        duty_id=None,
        fee_id=None,
        fee_type=None,
        additional_fee_id=None,
        additional_fee_name=None,
        **money("additional_fee_price", None, None),
        **sale_money(("50.000000000", "67.500000000"), ("4.125000000", "5.568750000")),
    )
    sale_shipping = row(
        agreement_id="agr-1",
        sale_id="sale-2",
        type="ShippingLineSale",
        action_type="REMOVAL",
        line_type="SHIPPING",
        quantity=None,
        line_item_id=None,
        shipping_line_id="ship-1",
        duty_id=None,
        fee_id=None,
        fee_type=None,
        additional_fee_id=None,
        additional_fee_name=None,
        **money("additional_fee_price", None, None),
        **sale_money(("10.000000000", "13.500000000")),
    )
    sale_fee = row(
        agreement_id="agr-2",
        sale_id="sale-3",
        type="AdditionalFeeSale",
        action_type="ADDITION",
        line_type="ADDITIONAL_FEE",
        quantity=None,
        line_item_id=None,
        shipping_line_id=None,
        duty_id=None,
        fee_id=None,
        fee_type=None,
        additional_fee_id="af-1",
        additional_fee_name="Restocking",
        **money("additional_fee_price", "15.000000000", "20.250000000"),
        **sale_money(("15.000000000", "20.250000000")),
    )
    sale_source_fee = row(
        agreement_id="agr-2",
        sale_id="sale-4",
        type="FeeSale",
        action_type="ADDITION",
        line_type="FEE",
        quantity=None,
        line_item_id=None,
        shipping_line_id=None,
        duty_id=None,
        fee_id="fee-1",
        fee_type="ReturnFee",
        additional_fee_id=None,
        additional_fee_name=None,
        **money("additional_fee_price", None, None),
        **sale_money(("5.000000000", "6.750000000")),
    )
    sale_tax = row(
        agreement_id="agr-1",
        sale_id="sale-1",
        sale_tax_id="stax-1",
        position=0,
        title="CA Sales Tax",
        rate=Decimal("0.082500000"),
        channel_liable=False,
        **money("amount", "4.125000000", "5.568750000"),
        **money("price", "4.125000000", "5.568750000"),
    )
    sale_tax_2 = row(
        agreement_id="agr-1",
        sale_id="sale-1",
        sale_tax_id="stax-2",
        position=1,
        title="Stamp",
        rate=None,
        channel_liable=None,
        **money("amount", "0.000000001", "0.000000001"),
        **money("price", "0.000000001", "0.000000001"),
    )
    return {
        "orders__agreements": (
            cols(
                KEY_COLS,
                [
                    ("agreement_id", "varchar"),
                    ("type", "varchar"),
                    ("happened_at", "timestamptz"),
                    ("reason", "varchar"),
                    ("refund_id", "varchar"),
                    ("return_id", "varchar"),
                ],
            ),
            [agreement_refund, agreement_return],
        ),
        "orders__agreements__sales": (
            cols(
                KEY_COLS,
                [
                    ("agreement_id", "varchar"),
                    ("sale_id", "varchar"),
                    ("type", "varchar"),
                    ("action_type", "varchar"),
                    ("line_type", "varchar"),
                    ("quantity", "decimal(19, 0)"),
                    ("line_item_id", "varchar"),
                    ("shipping_line_id", "varchar"),
                    ("duty_id", "varchar"),
                    ("fee_id", "varchar"),
                    ("fee_type", "varchar"),
                    ("additional_fee_id", "varchar"),
                    ("additional_fee_name", "varchar"),
                ],
                money_cols("additional_fee_price"),
                agreement_sale_money,
            ),
            [sale_product, sale_shipping, sale_fee, sale_source_fee],
        ),
        "orders__agreements__sales__taxes": (
            cols(
                KEY_COLS,
                [
                    ("agreement_id", "varchar"),
                    ("sale_id", "varchar"),
                    ("sale_tax_id", "varchar"),
                    ("position", "decimal(19, 0)"),
                ],
                TAX_COLS,
                money_cols("amount"),
                money_cols("price"),
            ),
            [sale_tax, sale_tax_2],
        ),
    }
