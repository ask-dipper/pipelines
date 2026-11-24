"""Source-shaped ShopifyQL finance reports: gift cards, store credit and
subscriptions, with the last successful read of each day.

Gift card, store credit summary and subscription rows are Shopify's own daily
totals. Store credit transactions are one row per credit, debit or expiry.
Each complete read replaces its shop/day, including an empty result.
"""

from analytics_ingestion.shopify.columns import (
    SHOP_ID,
    Tables,
    decimal,
    integer,
    text,
    timestamp,
)
from analytics_ingestion.shopify.pipeline import Column
from analytics_ingestion.shopify.report_model import DAY, EVIDENCE_COLUMNS, METADATA

DATASET_DESCRIPTION = (
    "Shopify gift card, store credit and subscription reports, by the shop's "
    "calendar day."
)
TABLE_DESCRIPTIONS = {
    "gift_cards": (
        "Shopify's gift card liability totals by shop, shop-local day and gift "
        "card currency: balances, issues, sales, adjustments and disables."
    ),
    "store_credit_summaries": (
        "Shopify's store credit balance totals by shop, shop-local day and "
        "store credit currency."
    ),
    "store_credit_transactions": (
        "Each store credit credit, debit or expiry by shop and shop-local day, "
        "with the customer, order and company it belongs to."
    ),
    "subscriptions": (
        "Shopify's daily subscription counts by shop and shop-local day: "
        "active, added and canceled."
    ),
    **{
        f"{kind}_report_days": (
            f"Last successful {kind.replace('_', ' ')} read per shop/day, "
            "including empty days; closed days can still be revised by Shopify."
        )
        for kind in (
            "gift_cards",
            "store_credit_summaries",
            "store_credit_transactions",
            "subscriptions",
        )
    },
}
CURRENCY = text(
    "currency_code",
    "Currency Shopify reports the row's amounts in; null when Shopify gives none.",
)
# The daily totals are grouped by currency, so each row has one.
GROUP_CURRENCY = text(
    "currency_code",
    "Currency the row's totals are grouped by and its amounts are in.",
    nullable=False,
)


def _money(name: str, meaning: str) -> Column:
    return decimal(name, f"{meaning}, in currency_code; null when Shopify gives none.")


def _tally(name: str, meaning: str) -> Column:
    return integer(name, meaning, nullable=False)


GIFT_CARD_COLUMNS = [
    SHOP_ID,
    DAY,
    GROUP_CURRENCY,
    _money(
        "starting_gift_card_balance",
        "Outstanding gift card liability at the start of the day",
    ),
    _money(
        "issued_gift_card_balance", "Liability added by gift cards issued, not sold"
    ),
    _money("sold_gift_card_balance", "Liability added by gift cards sold"),
    _money("adjusted_gift_card_value", "Net value of gift card adjustments"),
    _money("disabled_gift_card_value", "Value removed by disabling gift cards"),
    _money(
        "ending_gift_card_balance", "Outstanding gift card liability at the day's end"
    ),
    _money(
        "gift_card_balance_net_change",
        "Ending minus starting gift card liability for the day",
    ),
    _tally("gift_cards_issued", "Number of gift cards issued during the day."),
    _tally("gift_cards_adjusted", "Number of gift cards adjusted during the day."),
    _tally("gift_cards_disabled", "Number of gift cards disabled during the day."),
    *METADATA,
]
STORE_CREDIT_SUMMARY_COLUMNS = [
    SHOP_ID,
    DAY,
    GROUP_CURRENCY,
    _money(
        "starting_store_credit_balance",
        "Outstanding store credit across customers at the start of the day",
    ),
    _money(
        "ending_store_credit_balance",
        "Outstanding store credit across customers at the day's end",
    ),
    _money(
        "store_credit_balance_net_change",
        "Ending minus starting store credit balance for the day",
    ),
    *METADATA,
]
STORE_CREDIT_TRANSACTION_COLUMNS = [
    SHOP_ID,
    DAY,
    text(
        "store_credit_id",
        "Shopify's number for the store credit transaction, unique per shop.",
        nullable=False,
    ),
    timestamp(
        "occurred_at",
        "UTC instant of the transaction, to the second.",
        nullable=False,
    ),
    text(
        "store_credit_event",
        "What caused the movement, such as Adjustment, Order payment or Order refund.",
    ),
    text(
        "store_credit_source",
        "Who made the movement: Shopify, an app's name or a staff member's name.",
    ),
    CURRENCY,
    timestamp(
        "store_credit_expires_at",
        "UTC instant the credited amount expires; null when it does not.",
    ),
    text("customer_id", "Shopify global ID of the customer whose credit moved."),
    text("order_id", "Shopify global ID of the order the movement belongs to."),
    text("company_id", "Shopify global ID of the B2B company, if any."),
    text(
        "company_location_id", "Shopify global ID of the B2B company location, if any."
    ),
    _money("credited_store_credit_value", "Store credit added by this transaction"),
    _money("debited_store_credit_value", "Store credit spent by this transaction"),
    _money("expired_store_credit_value", "Store credit expired by this transaction"),
    *METADATA,
]
SUBSCRIPTION_COLUMNS = [
    SHOP_ID,
    DAY,
    _tally(
        "active_subscriptions",
        "Active subscriptions at Shopify's latest measurement in the day.",
    ),
    _tally("subscriptions_added", "Subscriptions customers added during the day."),
    _tally(
        "subscriptions_canceled", "Subscriptions customers canceled during the day."
    ),
    *METADATA,
]

TABLES: Tables = {
    "gift_cards": GIFT_CARD_COLUMNS,
    "gift_cards_report_days": EVIDENCE_COLUMNS,
    "store_credit_summaries": STORE_CREDIT_SUMMARY_COLUMNS,
    "store_credit_summaries_report_days": EVIDENCE_COLUMNS,
    "store_credit_transactions": STORE_CREDIT_TRANSACTION_COLUMNS,
    "store_credit_transactions_report_days": EVIDENCE_COLUMNS,
    "subscriptions": SUBSCRIPTION_COLUMNS,
    "subscriptions_report_days": EVIDENCE_COLUMNS,
}
