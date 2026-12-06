"""Raw-shaped Shopify refunds, discounts and taxes for the commercial staging
tests, on the order of ``tests.shopify_commercial_rows``."""

from decimal import Decimal

from tests.shopify_commercial_rows import (
    KEY_COLS,
    MONEY,
    TAX_COLS,
    Tables,
    at,
    cols,
    money,
    money_cols,
    row,
)


def refund_tables() -> Tables:
    """One refund with its lines, adjustments, shipping lines and duties."""
    refund = row(
        refund_id="refund-1",
        return_id=None,
        note="Private note",
        created_at=at(2, 0),
        updated_at=at(3, 10),
        processed_at=at(2, 9),
        **money("total_refunded", "30.000000000", "40.500000000"),
    )
    refund_line = row(
        refund_id="refund-1",
        refund_line_item_id="rli-1",
        line_item_id="line-1",
        quantity=1,
        **money("subtotal", "50.000000000", "67.500000000"),
        **money("total_tax", "4.125000000", "5.568750000"),
    )
    adjustment_fee = row(
        refund_id="refund-1",
        adjustment_id="adj-1",
        reason="return handling fee",
        **money("amount", "15.000000000", "20.250000000"),
        **money("tax_amount", "0.000000000", "0.000000000"),
    )
    adjustment_negative = row(
        refund_id="refund-1",
        adjustment_id="adj-2",
        reason=None,
        **money("amount", "-4.000000000", "-5.400000000"),
        **money("tax_amount", "0.000000000", "0.000000000"),
    )
    shipping_refund = row(
        refund_id="refund-1",
        refund_shipping_line_id="rsl-1",
        shipping_line_id="ship-1",
        **money("subtotal_amount", "10.000000000", "13.500000000"),
        **money("tax_amount", "0.000000000", "0.000000000"),
    )
    shipping_refund_unlinked = row(
        refund_id="refund-1",
        refund_shipping_line_id="rsl-2",
        shipping_line_id=None,
        **money("subtotal_amount", "0.000000000", "0.000000000"),
        **money("tax_amount", "0.000000000", "0.000000000"),
    )
    duty_refund = row(
        refund_id="refund-1",
        position=0,
        duty_id="duty-1",
        **money("amount", "3.000000000", "4.050000000"),
    )
    duty_refund_unlinked = row(
        refund_id="refund-1",
        position=1,
        duty_id=None,
        **money("amount", "1.000000000", "1.350000000"),
    )
    return {
        "orders__refunds": (
            cols(
                KEY_COLS,
                [
                    ("refund_id", "varchar"),
                    ("return_id", "varchar"),
                    ("created_at", "timestamptz"),
                    ("updated_at", "timestamptz"),
                    ("processed_at", "timestamptz"),
                    ("note", "varchar"),
                ],
                money_cols("total_refunded"),
            ),
            [refund],
        ),
        "orders__refunds__lines": (
            cols(
                KEY_COLS,
                [
                    ("refund_id", "varchar"),
                    ("refund_line_item_id", "varchar"),
                    ("line_item_id", "varchar"),
                    ("quantity", "decimal(19, 0)"),
                ],
                money_cols("subtotal"),
                money_cols("total_tax"),
            ),
            [refund_line],
        ),
        "orders__refunds__adjustments": (
            cols(
                KEY_COLS,
                [
                    ("refund_id", "varchar"),
                    ("adjustment_id", "varchar"),
                    ("reason", "varchar"),
                ],
                money_cols("amount"),
                money_cols("tax_amount"),
            ),
            [adjustment_fee, adjustment_negative],
        ),
        "orders__refunds__shipping_lines": (
            cols(
                KEY_COLS,
                [
                    ("refund_id", "varchar"),
                    ("refund_shipping_line_id", "varchar"),
                    ("shipping_line_id", "varchar"),
                ],
                money_cols("subtotal_amount"),
                money_cols("tax_amount"),
            ),
            [shipping_refund, shipping_refund_unlinked],
        ),
        "orders__refunds__duties": (
            cols(
                KEY_COLS,
                [
                    ("refund_id", "varchar"),
                    ("position", "decimal(19, 0)"),
                    ("duty_id", "varchar"),
                ],
                money_cols("amount"),
            ),
            [duty_refund, duty_refund_unlinked],
        ),
    }


def discount_and_tax_tables() -> Tables:
    """Discount applications, their allocations, and line and shipping taxes."""
    discount_code = row(
        application_index=0,
        type="DiscountCodeApplication",
        allocation_method="ACROSS",
        target_selection="ALL",
        target_type="LINE_ITEM",
        code="SAVE10",
        title=None,
        description=None,
        value_type="MoneyV2",
        value_amount=Decimal("10.000000000"),
        value_currency="USD",
        value_percentage=None,
    )
    discount_free_shipping = row(
        application_index=1,
        type="AutomaticDiscountApplication",
        allocation_method="EACH",
        target_selection="ENTITLED",
        target_type=" shipping_line ",
        code=None,
        title="Free shipping",
        description=None,
        value_type="PricingPercentageValue",
        value_amount=None,
        value_currency=None,
        value_percentage=Decimal("100.000000000"),
    )
    discount_manual = row(
        application_index=2,
        type="ManualDiscountApplication",
        allocation_method="ONE",
        target_selection="EXPLICIT",
        target_type="LINE_ITEM",
        code=None,
        title="Goodwill",
        description="Manual adjustment",
        value_type="MoneyV2",
        value_amount=Decimal("3.333333333"),
        value_currency="USD",
        value_percentage=None,
    )
    line_alloc_discount = row(
        line_item_id="line-1",
        position=0,
        application_index=0,
        **money("allocated_amount", "6.666666667", "9.000000000"),
    )
    line_alloc_manual = row(
        line_item_id="line-1",
        position=1,
        application_index=2,
        **money("allocated_amount", "3.333333333", "4.500000000"),
    )
    shipping_alloc = row(
        shipping_line_id="ship-1",
        position=0,
        application_index=1,
        **money("allocated_amount", "10.000000000", "13.500000000"),
    )
    line_tax = row(
        line_item_id="line-1",
        position=0,
        title="CA Sales Tax",
        rate=Decimal("0.082500000"),
        channel_liable=None,
        **money("price", "8.250000000", "11.137500000"),
    )
    shipping_tax = row(
        shipping_line_id="ship-1",
        position=0,
        title="Shipping tax",
        rate=None,
        channel_liable=True,
        **money("price", "0.123456789", "0.166666662"),
    )
    return {
        "orders__discount_applications": (
            cols(
                KEY_COLS,
                [
                    ("application_index", "decimal(19, 0)"),
                    ("type", "varchar"),
                    ("allocation_method", "varchar"),
                    ("target_selection", "varchar"),
                    ("target_type", "varchar"),
                    ("code", "varchar"),
                    ("title", "varchar"),
                    ("description", "varchar"),
                    ("value_type", "varchar"),
                    ("value_amount", MONEY),
                    ("value_currency", "varchar"),
                    ("value_percentage", MONEY),
                ],
            ),
            [discount_code, discount_free_shipping, discount_manual],
        ),
        "orders__lines__discount_allocations": (
            cols(
                KEY_COLS,
                [
                    ("line_item_id", "varchar"),
                    ("position", "decimal(19, 0)"),
                    ("application_index", "decimal(19, 0)"),
                ],
                money_cols("allocated_amount"),
            ),
            [line_alloc_discount, line_alloc_manual],
        ),
        "orders__shipping_lines__discount_allocations": (
            cols(
                KEY_COLS,
                [
                    ("shipping_line_id", "varchar"),
                    ("position", "decimal(19, 0)"),
                    ("application_index", "decimal(19, 0)"),
                ],
                money_cols("allocated_amount"),
            ),
            [shipping_alloc],
        ),
        "orders__lines__tax_lines": (
            cols(
                KEY_COLS,
                [("line_item_id", "varchar"), ("position", "decimal(19, 0)")],
                TAX_COLS,
                money_cols("price"),
            ),
            [line_tax],
        ),
        "orders__shipping_lines__tax_lines": (
            cols(
                KEY_COLS,
                [("shipping_line_id", "varchar"), ("position", "decimal(19, 0)")],
                TAX_COLS,
                money_cols("price"),
            ),
            [shipping_tax],
        ),
    }
