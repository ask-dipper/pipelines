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

from analytics_ingestion.shopify.pipeline import Column


def _t(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "text", nullable, description=description)


def _ts(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "timestamp", nullable, description=description)


def _b(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bool", nullable, description=description)


def _n(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bigint", nullable, description=description)


def _d(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "decimal", nullable, description=description)


SHOP_ID = _t("shop_id", "Shopify global ID of the shop the row was read from.", False)
BATCH_ID = _t("batch_id", "Dagster run ID of the ingestion run.", False)


def _provenance(record: str) -> list[Column]:
    return [
        _t("_batch_id", "Dagster run ID of the run that loaded the row.", False),
        _ts("_observed_at", f"UTC instant ingestion read the {record}.", False),
        _t(
            "_extraction_kind",
            f"How the run selected the {record}: refresh, reextract or sweep.",
            False,
        ),
    ]


def _hash(record: str) -> Column:
    return _t(
        "content_hash",
        f"SHA-256 of the {record}'s parsed fields and children, without "
        "updated_at fields.",
        False,
    )


def _source(record: str) -> list[Column]:
    return [
        _t("_query_version", "Fingerprint of the GraphQL query documents used.", False),
        _n(
            "_extraction_revision",
            f"Raw contract revision that parsed the {record}.",
            False,
        ),
        _t(
            "_api_version",
            f"Shopify Admin API version that served the {record}.",
            False,
        ),
    ]


def _rejects(key: Column, record: str) -> list[Column]:
    return [
        SHOP_ID,
        key,
        _ts("updated_at", f"Shopify updated_at of the rejected {record}.", False),
        _t("run_id", "Dagster run ID of the run that rejected the version.", False),
        _t("error", "Why the version failed the field contract.", False),
        _ts("rejected_at", "UTC instant the run recorded the reject.", False),
    ]


DISCOUNTS_TABLE = "discounts"
CODES_TABLE = "discount_codes"
DISCOUNT_REJECTS_TABLE = "shopify_discount_rejects"
CODE_REJECTS_TABLE = "shopify_discount_code_rejects"
EVIDENCE_TABLE = "discount_batch_evidence"
DISCOUNT_SEEN_TABLE = "discount_observations"

DISCOUNT_ID = _t(
    "discount_id",
    "Shopify global ID of the discount: a DiscountCodeNode or DiscountAutomaticNode.",
    False,
)
CODE_ID = _t("code_id", "Shopify global ID of the redeem code.", False)
_POSITION = _n(
    "position", "Zero-based position in the source list; not a durable ID.", False
)


def _value(side: str, what: str) -> list[Column]:
    return [
        _t(
            f"{side}_value_type",
            f"Kind of {what}: DiscountPercentage, DiscountAmount or "
            "DiscountOnQuantity.",
        ),
        _d(
            f"{side}_percentage",
            f"Share of the price taken off {what}, from 0 to 1; 1 is free.",
        ),
        _d(f"{side}_amount", f"Fixed amount taken off {what}."),
        _t(f"{side}_currency_code", f"Currency of {side}_amount."),
        _b(
            f"{side}_applies_on_each_item",
            f"Whether {side}_amount comes off each item rather than once.",
        ),
    ]


DISCOUNT_COLUMNS = [
    SHOP_ID,
    DISCOUNT_ID,
    _ts(
        "updated_at",
        "Shopify updated_at of the discount when this content was first read.",
        False,
    ),
    _t("method", "code, redeemed with a code, or automatic.", False),
    _t(
        "discount_type",
        "Shopify type, such as DiscountCodeBasic, DiscountCodeBxgy (buy X get Y), "
        "DiscountCodeFreeShipping or DiscountAutomaticApp.",
        False,
    ),
    _t("title", "Discount title; for many code discounts, the code itself.", False),
    _ts("created_at", "UTC instant Shopify created the discount.", False),
    _ts("starts_at", "UTC instant the discount becomes usable.", False),
    _ts("ends_at", "UTC instant the discount stops being usable; null if never."),
    _b(
        "combines_with_order_discounts",
        "Whether the discount can be used with order discounts.",
    ),
    _b(
        "combines_with_product_discounts",
        "Whether the discount can be used with product discounts.",
    ),
    _b(
        "combines_with_shipping_discounts",
        "Whether the discount can be used with shipping discounts.",
    ),
    _t(
        "buyer_selection",
        "Who may use it: DiscountBuyerSelectionAll, DiscountCustomers or "
        "DiscountCustomerSegments (see discounts__buyers).",
    ),
    _b(
        "applies_once_per_customer",
        "Whether each customer can use the code once; null for automatic discounts.",
    ),
    _n(
        "usage_limit",
        "Times the discount can be used in total; null when unlimited or automatic.",
    ),
    _n(
        "recurring_cycle_limit",
        "Subscription billing cycles the discount applies to; null for buy X get Y.",
    ),
    _n(
        "uses_per_order_limit",
        "Times a buy X get Y discount applies in one order; null when unlimited.",
    ),
    _b(
        "applies_on_one_time_purchase",
        "Whether it applies to one-time purchases; null when Shopify does not say.",
    ),
    _b(
        "applies_on_subscription",
        "Whether it applies to subscription purchases; null when Shopify does not say.",
    ),
    *_value("gets", "what the customer gets"),
    _t(
        "gets_effect_type",
        "For DiscountOnQuantity, the kind of reduction on the items the customer "
        "gets: DiscountPercentage or DiscountAmount.",
    ),
    _n("gets_quantity", "Items the customer gets, for DiscountOnQuantity."),
    _t(
        "gets_items_type",
        "What the customer gets: AllDiscountItems, DiscountProducts or "
        "DiscountCollections (see discounts__items).",
    ),
    _t(
        "buys_value_type",
        "What a buy X get Y customer must buy first: DiscountQuantity or "
        "DiscountPurchaseAmount.",
    ),
    _n("buys_quantity", "Items the customer must buy, for DiscountQuantity."),
    _d("buys_amount", "Amount the customer must spend, for DiscountPurchaseAmount."),
    _b("buys_is_one_time_purchase", "Whether one-time purchases count as bought."),
    _b("buys_is_subscription", "Whether subscription purchases count as bought."),
    _t(
        "buys_items_type",
        "What the customer must buy: AllDiscountItems, DiscountProducts or "
        "DiscountCollections (see discounts__items).",
    ),
    _t(
        "minimum_type",
        "Minimum purchase: DiscountMinimumQuantity, DiscountMinimumSubtotal, "
        "or null for none.",
    ),
    _n("minimum_quantity", "Items the order must hold, for DiscountMinimumQuantity."),
    _d(
        "minimum_subtotal_amount",
        "Subtotal the order must reach, for DiscountMinimumSubtotal.",
    ),
    _t("minimum_subtotal_currency_code", "Currency of minimum_subtotal_amount."),
    _d(
        "max_shipping_price_amount",
        "Highest shipping rate a free-shipping discount covers; null for any rate.",
    ),
    _t("max_shipping_price_currency_code", "Currency of max_shipping_price_amount."),
    _t(
        "destination_type",
        "Where free shipping applies: DiscountCountries (see discounts__countries) "
        "or DiscountCountryAll.",
    ),
    _b(
        "destination_includes_rest_of_world",
        "Whether free shipping also covers countries not listed.",
    ),
    _b("destination_all_countries", "Whether free shipping covers every country."),
    _t("app_id", "Shopify global ID of the app whose function computes the discount."),
    _t("app_title", "Title of that app."),
    _t("app_key", "Client ID of that app."),
    _t("app_function_id", "ID of the app's discount function."),
    _t("app_discount_title", "Title of the app's discount type."),
    _t("app_discount_description", "Description of the app's discount type."),
    *_provenance("discount"),
    _hash("discount"),
    *_source("discount"),
]

_DISCOUNT_KEYS = [
    SHOP_ID,
    DISCOUNT_ID,
    _ts("discount_updated_at", "updated_at of the discount version.", False),
]

# Child path under the discounts root -> columns (``discounts__<path>``).
DISCOUNT_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tags",): [
        *_DISCOUNT_KEYS,
        _POSITION,
        _t("tag", "Discount tag as entered.", False),
    ],
    ("classes",): [
        *_DISCOUNT_KEYS,
        _POSITION,
        _t("discount_class", "What it reduces: PRODUCT, ORDER or SHIPPING.", False),
    ],
    ("buyers",): [
        *_DISCOUNT_KEYS,
        _POSITION,
        _t(
            "buyer_id",
            "Shopify global ID of a Customer or Segment that may use the discount.",
            False,
        ),
    ],
    ("items",): [
        *_DISCOUNT_KEYS,
        _t(
            "side",
            "customer_gets: items the discount reduces; customer_buys: items a buy "
            "X get Y customer must buy first.",
            False,
        ),
        _n(
            "position",
            "Zero-based position in its list of products, variants or collections.",
            False,
        ),
        _t(
            "item_id",
            "Shopify global ID of a Product, ProductVariant or Collection.",
            False,
        ),
    ],
    ("countries",): [
        *_DISCOUNT_KEYS,
        _POSITION,
        _t("country_code", "Two-letter country code free shipping reaches.", False),
    ],
    ("metafields",): [
        *_DISCOUNT_KEYS,
        _t("metafield_id", "Shopify global ID of the metafield.", False),
        _t("namespace", "Metafield namespace.", False),
        _t("key", "Metafield key within its namespace.", False),
        _t("type", "Metafield value type, such as single_line_text_field.", False),
        _t("value", "Value of the discount metafield as Shopify serializes it."),
        _ts("created_at", "UTC instant the metafield was created."),
        _ts("updated_at", "UTC instant the metafield last changed."),
    ],
}

CODE_COLUMNS = [
    SHOP_ID,
    CODE_ID,
    DISCOUNT_ID,
    _ts(
        "updated_at",
        "Shopify updated_at of the code's discount when a run last read the "
        "code; not a property of the code.",
        False,
    ),
    _t("code", "Text a customer enters at checkout, as Shopify stores it.", False),
    _ts("created_at", "UTC instant Shopify created the code.", False),
    _t("created_by_app_id", "Shopify global ID of the app that created the code."),
    *_provenance("code"),
    *_source("code"),
]

DISCOUNT_REJECT_COLUMNS = _rejects(DISCOUNT_ID, "discount version")
CODE_REJECT_COLUMNS = _rejects(CODE_ID, "code")
DISCOUNT_SEEN_COLUMNS = [
    SHOP_ID,
    DISCOUNT_ID,
    _ts(
        "updated_at",
        "Shopify updated_at of the discount when a run last read it.",
        False,
    ),
    *_provenance("discount"),
    _hash("discount"),
]
EVIDENCE_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    _t("entity", "What the row covers: discounts or discount_codes.", False),
    _t("kind", "Run kind: refresh, reextract or sweep.", False),
    _ts(
        "window_start",
        "Inclusive UTC start of the covered updated_at window; 1970 when the "
        "entity was read without one.",
        False,
    ),
    _ts("window_end", "Exclusive UTC end of the covered updated_at window.", False),
    _t(
        "completeness",
        "complete, or partial when records changed during the read and were "
        "skipped, or records are still rejected.",
        False,
    ),
    _b("is_full_sweep", "Whether the run read every record of the entity.", False),
    _ts("observed_started_at", "UTC instant extraction started."),
    _ts("observed_finished_at", "UTC instant extraction finished."),
    _ts("completed_at", "UTC instant the run recorded this evidence after its load."),
    _n(
        "records_observed",
        "Complete discounts the run read, or new codes it loaded.",
    ),
    _n(
        "versions_loaded",
        "Discounts whose content had changed, loaded as versions; always 0 "
        "for codes, which are appended and counted in records_observed.",
    ),
    _n("rejects", "Records still rejected after the run, including older rejects."),
    _n("pages", "Source pages the run read."),
    _t("load_ids", "Comma-separated dlt load IDs the run committed."),
    _t("api_version", "Shopify Admin API version the run used.", False),
    _t("query_version", "Fingerprint of the GraphQL query documents used.", False),
    _n("extraction_revision", "Raw contract revision of the run's parser."),
]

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
