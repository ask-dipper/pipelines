"""Raw discount contract: table and column declarations.

Physical tables in the discount dataset (``SHOPIFY_DISCOUNTS_DATASET``):

==================================  ==========================================
Table                               Content
==================================  ==========================================
``discounts``                       One row per discount version
``discounts__tags``                 Tags, original values
``discounts__classes``              What the discount reduces
``discounts__buyers``               Customers or segments who may use it
``discounts__items``                Products, variants or collections
``discounts__countries``            Countries free shipping reaches
``discounts__metafields``           Metafield values
``discount_codes``                  One row per redeem code
``discount_observations``           Content hash and last read per discount
``discount_batch_evidence``         One row per entity per run
``shopify_discount_rejects``        Discounts that broke the contract
``shopify_discount_code_rejects``   Always empty; see below
==================================  ==========================================

Discounts keep versions like the product catalog: the key is the discount ID
and ``updated_at``, and a version loads only when its content differs from
the content last read (``content_hash``). Usage counts and status are not
read, so a sale or an expiry adds no version: ``starts_at`` and ``ends_at``
say when a version applies. History starts at the first load.

Redeem codes are kept apart from the discount's content: a bulk discount
holds up to hundreds of thousands. Each run adds only codes newer than the
last code stored for the discount; a code never changes, and none is ever
removed. To find what an order's code meant, match ``discount_codes.code``,
then the discount version whose ``updated_at`` is the latest at or before the
order. After a discount is deleted Shopify lets a new discount reuse its
codes, so a code can belong to more than one discount; prefer the one whose
``starts_at`` and ``ends_at`` cover the order.

A redeem code that breaks the contract fails the run instead of being
rejected: a code cannot be read again by its own ID. Its rejects table exists
only because every entity of the shared load cycle declares one.

Deletions: a full sweep reads every discount that exists, so a discount whose
``_observed_at`` in ``discount_observations`` is before the
``observed_started_at`` of the latest sweep with ``entity = 'discounts'`` and
``completeness = 'complete'`` in ``discount_batch_evidence`` no longer exists
in Shopify.
"""

from __future__ import annotations

from analytics_ingestion.shopify.columns import (
    POSITION,
    SHOP_ID,
    Tables,
    boolean,
    decimal,
    evidence_columns,
    integer,
    metafield_columns,
    nested,
    provenance,
    reject_columns,
    seen_columns,
    source_metadata,
    text,
    timestamp,
    version_metadata,
)
from analytics_ingestion.shopify.pipeline import Column

DISCOUNTS_TABLE = "discounts"
CODES_TABLE = "discount_codes"
DISCOUNT_REJECTS_TABLE = "shopify_discount_rejects"
CODE_REJECTS_TABLE = "shopify_discount_code_rejects"
EVIDENCE_TABLE = "discount_batch_evidence"
DISCOUNT_SEEN_TABLE = "discount_observations"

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
    timestamp(
        "updated_at",
        "Shopify updated_at of the discount when this content was first read.",
        False,
    ),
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
    *version_metadata("discount"),
]

_DISCOUNT_KEYS = [
    SHOP_ID,
    DISCOUNT_ID,
    timestamp("discount_updated_at", "updated_at of the discount version.", False),
]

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
    timestamp(
        "updated_at",
        "Shopify updated_at of the code's discount when a run last read the "
        "code; not a property of the code.",
        False,
    ),
    text("code", "Text a customer enters at checkout, as Shopify stores it.", False),
    timestamp("created_at", "UTC instant Shopify created the code.", False),
    text("created_by_app_id", "Shopify global ID of the app that created the code."),
    *provenance("code"),
    *source_metadata("code"),
]

DISCOUNT_REJECT_COLUMNS = reject_columns(
    DISCOUNT_ID, "Shopify updated_at of the rejected discount version."
)
CODE_REJECT_COLUMNS = reject_columns(
    CODE_ID, "Shopify updated_at of the rejected code."
)
DISCOUNT_SEEN_COLUMNS = seen_columns(
    DISCOUNT_ID,
    "discount",
    "Shopify updated_at of the discount when a run last read it.",
)
EVIDENCE_COLUMNS = evidence_columns(
    "discounts or discount_codes",
    window_start=(
        "Inclusive UTC start of the covered updated_at window; 1970 when the "
        "entity was read without one."
    ),
    records_observed="Complete discounts the run read, or new codes it loaded.",
    versions_loaded=(
        "Discounts whose content had changed, loaded as versions; always 0 "
        "for codes, which are appended and counted in records_observed."
    ),
)

TABLES: Tables = {
    DISCOUNTS_TABLE: DISCOUNT_COLUMNS,
    **nested(DISCOUNTS_TABLE, DISCOUNT_NESTED_TABLES),
    CODES_TABLE: CODE_COLUMNS,
    DISCOUNT_SEEN_TABLE: DISCOUNT_SEEN_COLUMNS,
    EVIDENCE_TABLE: EVIDENCE_COLUMNS,
    DISCOUNT_REJECTS_TABLE: DISCOUNT_REJECT_COLUMNS,
    CODE_REJECTS_TABLE: CODE_REJECT_COLUMNS,
}

DATASET_DESCRIPTION = (
    "Raw Shopify discounts: the versions of each code and automatic discount "
    "that ingestion read, every redeem code, and run evidence."
)
# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    DISCOUNTS_TABLE: (
        "One row per (shop_id, discount_id, updated_at): a discount version, loaded "
        "when a run read content that differed from the content last read."
    ),
    "discounts__tags": "One row per tag of a discount version, by position.",
    "discounts__classes": "One row per discount class of a discount version.",
    "discounts__buyers": (
        "One row per customer or segment a discount version is limited to."
    ),
    "discounts__items": (
        "One row per product, variant or collection a discount version names, "
        "for what the customer gets or must buy."
    ),
    "discounts__countries": (
        "One row per country a free-shipping discount version reaches."
    ),
    "discounts__metafields": "One row per metafield of a discount version.",
    CODES_TABLE: (
        "One row per (shop_id, code_id): a redeem code of a code discount. Codes "
        "are added, never changed or removed."
    ),
    DISCOUNT_SEEN_TABLE: (
        "One row per discount: the content hash and time of the last read."
    ),
    EVIDENCE_TABLE: (
        "One row per entity per successful run, written after its records load."
    ),
    DISCOUNT_REJECTS_TABLE: "One row per discount version that failed the contract.",
    CODE_REJECTS_TABLE: (
        "Always empty: a redeem code that fails the contract fails the run."
    ),
}
