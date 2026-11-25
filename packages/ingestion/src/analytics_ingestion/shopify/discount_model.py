"""Raw discount contract: table and column declarations.

Physical tables in the discount dataset (``SHOPIFY_DISCOUNTS_DATASET``):

==================================  ==========================================
Table                               Content
==================================  ==========================================
``discounts``                       One row per discount
``discounts__tags``                 Tags, original values
``discounts__classes``              What the discount reduces
``discounts__buyers``               Customers or segments who may use it
``discounts__items``                Products, variants or collections
``discounts__countries``            Countries free shipping reaches
``discounts__metafields``           Metafield values
``discount_codes``                  One row per redeem code
``discount_ids``                    One row per discount Shopify has now
==================================  ==========================================

``discounts`` is merged on its key: a load writes each discount updated in
its window as Shopify has it now, with its children. ``discount_codes`` holds
the codes of those discounts, and the codes created in the window of every
active or scheduled code discount, merged on the code's key. Every child row
carries the keys of its record; consumers never need dlt's ``_dlt_*`` keys.

``discount_ids`` is a snapshot, replaced by each load: a discount missing
from it has been deleted in Shopify, and staging leaves it and its codes out.
"""

from __future__ import annotations

from analytics_ingestion.shopify.columns import (
    POSITION,
    SHOP_ID,
    Tables,
    boolean,
    decimal,
    integer,
    metafield_columns,
    nested,
    text,
    timestamp,
)
from analytics_ingestion.shopify.pipeline import Column

DISCOUNTS_TABLE = "discounts"
CODES_TABLE = "discount_codes"
IDS_TABLE = "discount_ids"

DISCOUNT_ID = text(
    "discount_id",
    "Shopify global ID of the discount: a DiscountCodeNode or DiscountAutomaticNode.",
    False,
)
CODE_ID = text("code_id", "Shopify global ID of the redeem code.", False)


def _value(side: str, what: str) -> list[Column]:
    return [
        text(
            f"{side}_value_type",
            f"Kind of {what}: DiscountPercentage, DiscountAmount or "
            "DiscountOnQuantity.",
        ),
        decimal(
            f"{side}_percentage",
            f"Share of the price taken off {what}, from 0 to 1; 1 is free.",
        ),
        decimal(f"{side}_amount", f"Fixed amount taken off {what}."),
        text(f"{side}_currency_code", f"Currency of {side}_amount."),
        boolean(
            f"{side}_applies_on_each_item",
            f"Whether {side}_amount comes off each item rather than once.",
        ),
    ]


DISCOUNT_COLUMNS = [
    SHOP_ID,
    DISCOUNT_ID,
    timestamp("updated_at", "UTC instant Shopify last changed the discount.", False),
    text("method", "code, redeemed with a code, or automatic.", False),
    text(
        "discount_type",
        "Shopify type, such as DiscountCodeBasic, DiscountCodeBxgy (buy X get Y), "
        "DiscountCodeFreeShipping or DiscountAutomaticApp.",
        False,
    ),
    text("title", "Discount title; for many code discounts, the code itself.", False),
    timestamp("created_at", "UTC instant Shopify created the discount.", False),
    timestamp("starts_at", "UTC instant the discount becomes usable.", False),
    timestamp("ends_at", "UTC instant the discount stops being usable; null if never."),
    boolean(
        "combines_with_order_discounts",
        "Whether the discount can be used with order discounts.",
    ),
    boolean(
        "combines_with_product_discounts",
        "Whether the discount can be used with product discounts.",
    ),
    boolean(
        "combines_with_shipping_discounts",
        "Whether the discount can be used with shipping discounts.",
    ),
    text(
        "buyer_selection",
        "Who may use it: DiscountBuyerSelectionAll, DiscountCustomers or "
        "DiscountCustomerSegments (see discounts__buyers).",
    ),
    boolean(
        "applies_once_per_customer",
        "Whether each customer can use the code once; null for automatic discounts.",
    ),
    integer(
        "usage_limit",
        "Times the discount can be used in total; null when unlimited or automatic.",
    ),
    integer(
        "recurring_cycle_limit",
        "Subscription billing cycles the discount applies to; null for buy X get Y.",
    ),
    integer(
        "uses_per_order_limit",
        "Times a buy X get Y discount applies in one order; null when unlimited.",
    ),
    boolean(
        "applies_on_one_time_purchase",
        "Whether it applies to one-time purchases; null when Shopify does not say.",
    ),
    boolean(
        "applies_on_subscription",
        "Whether it applies to subscription purchases; null when Shopify does not say.",
    ),
    *_value("gets", "what the customer gets"),
    text(
        "gets_effect_type",
        "For DiscountOnQuantity, the kind of reduction on the items the customer "
        "gets: DiscountPercentage or DiscountAmount.",
    ),
    integer("gets_quantity", "Items the customer gets, for DiscountOnQuantity."),
    text(
        "gets_items_type",
        "What the customer gets: AllDiscountItems, DiscountProducts or "
        "DiscountCollections (see discounts__items).",
    ),
    text(
        "buys_value_type",
        "What a buy X get Y customer must buy first: DiscountQuantity or "
        "DiscountPurchaseAmount.",
    ),
    integer("buys_quantity", "Items the customer must buy, for DiscountQuantity."),
    decimal(
        "buys_amount", "Amount the customer must spend, for DiscountPurchaseAmount."
    ),
    boolean("buys_is_one_time_purchase", "Whether one-time purchases count as bought."),
    boolean("buys_is_subscription", "Whether subscription purchases count as bought."),
    text(
        "buys_items_type",
        "What the customer must buy: AllDiscountItems, DiscountProducts or "
        "DiscountCollections (see discounts__items).",
    ),
    text(
        "minimum_type",
        "Minimum purchase: DiscountMinimumQuantity, DiscountMinimumSubtotal, "
        "or null for none.",
    ),
    integer(
        "minimum_quantity", "Items the order must hold, for DiscountMinimumQuantity."
    ),
    decimal(
        "minimum_subtotal_amount",
        "Subtotal the order must reach, for DiscountMinimumSubtotal.",
    ),
    text("minimum_subtotal_currency_code", "Currency of minimum_subtotal_amount."),
    decimal(
        "max_shipping_price_amount",
        "Highest shipping rate a free-shipping discount covers; null for any rate.",
    ),
    text("max_shipping_price_currency_code", "Currency of max_shipping_price_amount."),
    text(
        "destination_type",
        "Where free shipping applies: DiscountCountries (see discounts__countries) "
        "or DiscountCountryAll.",
    ),
    boolean(
        "destination_includes_rest_of_world",
        "Whether free shipping also covers countries not listed.",
    ),
    boolean("destination_all_countries", "Whether free shipping covers every country."),
    text(
        "app_id", "Shopify global ID of the app whose function computes the discount."
    ),
    text("app_title", "Title of that app."),
    text("app_key", "Client ID of that app."),
    text("app_function_id", "ID of the app's discount function."),
    text("app_discount_title", "Title of the app's discount type."),
    text("app_discount_description", "Description of the app's discount type."),
]

_DISCOUNT_KEYS = [SHOP_ID, DISCOUNT_ID]

# Child path under the discounts root -> columns (``discounts__<path>``).
DISCOUNT_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tags",): [
        *_DISCOUNT_KEYS,
        POSITION,
        text("tag", "Discount tag as entered.", False),
    ],
    ("classes",): [
        *_DISCOUNT_KEYS,
        POSITION,
        text("discount_class", "What it reduces: PRODUCT, ORDER or SHIPPING.", False),
    ],
    ("buyers",): [
        *_DISCOUNT_KEYS,
        POSITION,
        text(
            "buyer_id",
            "Shopify global ID of a Customer or Segment that may use the discount.",
            False,
        ),
    ],
    ("items",): [
        *_DISCOUNT_KEYS,
        text(
            "side",
            "customer_gets: items the discount reduces; customer_buys: items a buy "
            "X get Y customer must buy first.",
            False,
        ),
        integer(
            "position",
            "Zero-based position in its list of products, variants or collections.",
            False,
        ),
        text(
            "item_id",
            "Shopify global ID of a Product, ProductVariant or Collection.",
            False,
        ),
    ],
    ("countries",): [
        *_DISCOUNT_KEYS,
        POSITION,
        text("country_code", "Two-letter country code free shipping reaches.", False),
    ],
    ("metafields",): [*_DISCOUNT_KEYS, *metafield_columns("discount")],
}

CODE_COLUMNS = [
    SHOP_ID,
    CODE_ID,
    DISCOUNT_ID,
    text("code", "Text a customer enters at checkout, as Shopify stores it.", False),
    timestamp("created_at", "UTC instant Shopify created the code.", False),
    text("created_by_app_id", "Shopify global ID of the app that created the code."),
]

ID_COLUMNS = [SHOP_ID, DISCOUNT_ID]

TABLES: Tables = {
    DISCOUNTS_TABLE: DISCOUNT_COLUMNS,
    **nested(DISCOUNTS_TABLE, DISCOUNT_NESTED_TABLES),
    CODES_TABLE: CODE_COLUMNS,
    IDS_TABLE: ID_COLUMNS,
}

DATASET_DESCRIPTION = (
    "Raw Shopify discounts: each code and automatic discount as Shopify last "
    "had it when read, their redeem codes, and the IDs of the discounts "
    "Shopify has now."
)
# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    DISCOUNTS_TABLE: (
        "One row per (shop_id, discount_id): each discount as Shopify had it "
        "when a load last read it."
    ),
    "discounts__tags": "One row per tag of a discount, by position.",
    "discounts__classes": "One row per discount class of a discount.",
    "discounts__buyers": "One row per customer or segment a discount is limited to.",
    "discounts__items": (
        "One row per product, variant or collection a discount names, "
        "for what the customer gets or must buy."
    ),
    "discounts__countries": "One row per country a free-shipping discount reaches.",
    "discounts__metafields": "One row per metafield of a discount.",
    CODES_TABLE: "One row per (shop_id, code_id): a redeem code of a code discount.",
    IDS_TABLE: (
        "One row per (shop_id, discount_id): each discount Shopify has now, "
        "replaced by each load."
    ),
}
