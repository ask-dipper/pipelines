"""Raw product catalog contract: table and column declarations.

Physical tables in the product dataset (``SHOPIFY_PRODUCTS_DATASET``):

==========================================  ==================================
Table                                       Content
==========================================  ==================================
``products``                                One row per product version
``products__tags``                          Tags, original values
``products__option_values``                 Option values, with their option
``products__media``                         Images, videos and 3D models
``products__metafields``                    Metafield values
``products__publications``                  Publications the product is on
``products__variants``                      Variants of the product version
``products__variants__selected_options``    Option values a variant selects
``products__variants__metafields``          Variant metafield values
``collections``                             One row per collection version
``collections__rules``                      Rules of a smart collection
``collections__metafields``                 Metafield values
``collections__products``                   Products in the collection
``collections__publications``               Publications the collection is on
``publications``                            Publications seen by each sweep
``publication_channels``                    Channels of those publications
``product_batch_evidence``                  One row per entity per run
``shopify_product_rejects``                 Products that broke the contract
``shopify_collection_rejects``              Collections that broke it
==========================================  ==================================

Products and collections keep versions: the key is the record ID and
``updated_at``. A record loads as a version only when its content differs from
the content last read (``content_hash``), so ``updated_at`` of a version is
when that content was first read, and a version lasts until the next one.
Shopify advances ``updatedAt`` when stock changes; stock is not read here, so
a sale adds no version. Shopify offers no past versions, so history starts at
the first load and holds only the content a run saw. Every child row carries
the keys of its version; consumers never need dlt's ``_dlt_*`` keys.

``product_observations`` and ``collection_observations`` hold one row per
record: its newest ``updated_at``, the hash of its content, and when a run
last read it.

Deletions: a full sweep reads every record that exists, so a record whose
``_observed_at`` in its observations table is before the
``observed_started_at`` of the latest sweep of its entity with
``completeness = 'complete'`` in ``product_batch_evidence`` no longer exists
in Shopify. Each run writes one evidence row per entity; compare products only
with ``entity = 'products'``.
"""

from __future__ import annotations

from analytics_ingestion.shopify.customer_model import EXCLUDED_METAFIELD_PREFIXES
from analytics_ingestion.shopify.pipeline import Column

PRODUCTS_TABLE = "products"
COLLECTIONS_TABLE = "collections"
PRODUCT_REJECTS_TABLE = "shopify_product_rejects"
COLLECTION_REJECTS_TABLE = "shopify_collection_rejects"
PUBLICATIONS_TABLE = "publications"
CHANNELS_TABLE = "publication_channels"
EVIDENCE_TABLE = "product_batch_evidence"
PRODUCT_SEEN_TABLE = "product_observations"
COLLECTION_SEEN_TABLE = "collection_observations"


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
PRODUCT_ID = _t("product_id", "Shopify global ID of the product.", False)
COLLECTION_ID = _t("collection_id", "Shopify global ID of the collection.", False)
VARIANT_ID = _t("variant_id", "Shopify global ID of the variant.", False)
PUBLICATION_ID = _t("publication_id", "Shopify global ID of the publication.", False)
_POSITION = _n(
    "position", "Zero-based position in the source list; not a durable ID.", False
)


def _read(record: str) -> list[Column]:
    return [
        _t("_batch_id", "Dagster run ID of the run that loaded the row.", False),
        _ts("_observed_at", f"UTC instant ingestion read the {record}.", False),
        _t(
            "_extraction_kind",
            f"How the run selected the {record}: refresh, reextract or sweep.",
            False,
        ),
        _t(
            "content_hash",
            f"SHA-256 of the {record}'s parsed fields and children, without "
            "updated_at fields.",
            False,
        ),
    ]


def _seen(key: Column, record: str) -> list[Column]:
    return [
        SHOP_ID,
        key,
        _ts(
            "updated_at",
            f"Shopify updated_at of the {record} when a run last read it.",
            False,
        ),
        *_read(record),
    ]


def _metadata(record: str) -> list[Column]:
    return [
        *_read(record),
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


def _metafields(owner: str) -> list[Column]:
    return [
        _t("metafield_id", "Shopify global ID of the metafield.", False),
        _t("namespace", "Metafield namespace.", False),
        _t("key", "Metafield key within its namespace.", False),
        _t("type", "Metafield value type, such as single_line_text_field.", False),
        _t("value", f"Value of the {owner} metafield as Shopify serializes it."),
        _ts("created_at", "UTC instant the metafield was created."),
        _ts("updated_at", "UTC instant the metafield last changed."),
    ]


def _publications(owner: str) -> list[Column]:
    return [
        PUBLICATION_ID,
        _b("is_published", f"Whether the {owner} is published there now.", False),
        _ts(
            "published_at",
            f"UTC instant the {owner} was or will be published there.",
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


PRODUCT_COLUMNS = [
    SHOP_ID,
    PRODUCT_ID,
    _ts(
        "updated_at",
        "Shopify updated_at of the product when this content was first read.",
        False,
    ),
    _t("legacy_id", "Numeric product ID shown in Shopify admin URLs."),
    _t("title", "Product title.", False),
    _t("handle", "URL handle of the product.", False),
    _t("description_html", "Product description as HTML."),
    _t("vendor", "Vendor name; empty when none is set."),
    _t("product_type", "Merchant-defined product type; empty when none is set."),
    _t("status", "ACTIVE, ARCHIVED, DRAFT or UNLISTED.", False),
    _ts("created_at", "UTC instant Shopify created the product.", False),
    _ts("published_at", "UTC instant the product was published to the online store."),
    _t("template_suffix", "Theme template suffix of the product page."),
    _t("gift_card_template_suffix", "Theme template suffix for a gift card."),
    _b("is_gift_card", "Whether the product is a gift card."),
    _b("has_only_default_variant", "Whether the product has no real options."),
    _b("has_out_of_stock_variants", "Whether any variant is out of stock."),
    _b(
        "has_variants_requiring_components",
        "Whether any variant is a bundle that needs components.",
    ),
    _b("requires_selling_plan", "Whether the product sells only by subscription."),
    _b("tracks_inventory", "Whether Shopify tracks stock for the product."),
    _n("variant_count", "Shopify's count of the product's variants."),
    _n("media_count", "Shopify's count of the product's media."),
    _t("online_store_url", "Online store URL; null when not published there."),
    _t("online_store_preview_url", "Online store preview URL."),
    _t("seo_title", "Search engine title."),
    _t("seo_description", "Search engine description."),
    _t("category_id", "Shopify global ID of the standard product category."),
    _t("category_name", "Name of the standard product category."),
    _t("category_full_name", "Full path of the standard product category."),
    _d("min_variant_price_amount", "Lowest variant price in the shop currency."),
    _d("max_variant_price_amount", "Highest variant price in the shop currency."),
    _t("price_currency_code", "Currency of the variant price range."),
    _d(
        "min_variant_compare_at_price_amount",
        "Lowest variant compare-at price; null when no variant has one.",
    ),
    _d(
        "max_variant_compare_at_price_amount",
        "Highest variant compare-at price; null when no variant has one.",
    ),
    _t("compare_at_price_currency_code", "Currency of the compare-at price range."),
    _t("combined_listing_role", "PARENT or CHILD of a combined listing, or null."),
    _t("featured_media_id", "Shopify global ID of the featured media."),
    *_metadata("product"),
]

_PRODUCT_KEYS = [
    SHOP_ID,
    PRODUCT_ID,
    _ts("product_updated_at", "updated_at of the product version.", False),
]
_VARIANT_KEYS = [*_PRODUCT_KEYS, VARIANT_ID]

# Child path under the products root -> columns (``products__<path>``).
PRODUCT_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tags",): [*_PRODUCT_KEYS, _POSITION, _t("tag", "Product tag as entered.", False)],
    ("option_values",): [
        *_PRODUCT_KEYS,
        _t("option_id", "Shopify global ID of the option, such as Size.", False),
        _t("option_name", "Option name.", False),
        _n("option_position", "One-based position of the option.", False),
        _t("option_value_id", "Shopify global ID of the option value.", False),
        _t("option_value", "Option value, such as Large.", False),
        _n("position", "Zero-based position of the value in its option.", False),
        _b("has_variants", "Whether any variant uses the value."),
    ],
    ("media",): [
        *_PRODUCT_KEYS,
        _t("media_id", "Shopify global ID of the media.", False),
        _POSITION,
        _t("media_content_type", "IMAGE, VIDEO, EXTERNAL_VIDEO or MODEL_3D.", False),
        _t("status", "Media processing status, such as READY."),
        _t("alt_text", "Alternative text."),
        _t("source_url", "URL of the image, or of the original video or model."),
        _t("preview_image_url", "URL of the preview image."),
        _n("width", "Width in pixels of the image or preview image."),
        _n("height", "Height in pixels of the image or preview image."),
    ],
    ("metafields",): [*_PRODUCT_KEYS, *_metafields("product")],
    ("publications",): [*_PRODUCT_KEYS, *_publications("product")],
    ("variants",): [
        *_VARIANT_KEYS,
        _t("legacy_id", "Numeric variant ID shown in Shopify admin URLs."),
        _t("title", "Variant title, built from its option values.", False),
        _t("display_name", "Product title and variant title together."),
        _t("sku", "Stock keeping unit."),
        _t("barcode", "Barcode, such as a UPC or ISBN."),
        _n("position", "One-based position of the variant in the product.", False),
        _d("price_amount", "Price in the shop currency.", False),
        _d("compare_at_price_amount", "Compare-at price in the shop currency."),
        _b("is_taxable", "Whether tax is charged on the variant."),
        _t("inventory_item_id", "Shopify global ID of the inventory item.", False),
        _t("inventory_policy", "DENY or CONTINUE selling when out of stock."),
        _b("is_available_for_sale", "Whether the variant can be bought."),
        _b("requires_components", "Whether the variant is a bundle."),
        _b("shows_unit_price", "Whether the store shows a unit price."),
        _d("unit_price_amount", "Price per reference unit."),
        _t("unit_price_currency_code", "Currency of unit_price_amount."),
        _t("unit_price_measured_type", "VOLUME, WEIGHT, LENGTH, AREA or COUNT."),
        _d("unit_price_quantity_value", "Quantity of product the variant holds."),
        _t("unit_price_quantity_unit", "Unit of unit_price_quantity_value."),
        _n("unit_price_reference_value", "Quantity the unit price refers to."),
        _t("unit_price_reference_unit", "Unit of unit_price_reference_value."),
        _t("media_id", "Shopify global ID of the variant's first media."),
        _ts("created_at", "UTC instant Shopify created the variant.", False),
        _ts(
            "updated_at",
            "Shopify updated_at of the variant when this version was read.",
            False,
        ),
    ],
    ("variants", "selected_options"): [
        *_VARIANT_KEYS,
        _POSITION,
        _t("option_name", "Option name, such as Size.", False),
        _t("option_value", "Value the variant selects, such as Large.", False),
        _t("option_value_id", "Shopify global ID of the option value.", False),
    ],
    ("variants", "metafields"): [*_VARIANT_KEYS, *_metafields("variant")],
}

COLLECTION_COLUMNS = [
    SHOP_ID,
    COLLECTION_ID,
    _ts(
        "updated_at",
        "Shopify updated_at of the collection when this content was first read.",
        False,
    ),
    _t("legacy_id", "Numeric collection ID shown in Shopify admin URLs."),
    _t("title", "Collection title.", False),
    _t("handle", "URL handle of the collection.", False),
    _t("description_html", "Collection description as HTML."),
    _t("sort_order", "How products are ordered, such as MANUAL or BEST_SELLING."),
    _t("template_suffix", "Theme template suffix of the collection page."),
    _t("seo_title", "Search engine title."),
    _t("seo_description", "Search engine description."),
    _t("image_url", "URL of the collection image."),
    _t("image_alt_text", "Alternative text of the collection image."),
    _b("is_smart", "Whether rules, not a manual list, choose the products.", False),
    _b(
        "are_rules_disjunctive",
        "Whether a product matching any rule is included; null without rules.",
    ),
    _n("product_count", "Shopify's count of products in the collection."),
    _ts("created_at", "UTC instant Shopify created the collection."),
    *_metadata("collection"),
]

_COLLECTION_KEYS = [
    SHOP_ID,
    COLLECTION_ID,
    _ts("collection_updated_at", "updated_at of the collection version.", False),
]

# Child path under the collections root -> columns (``collections__<path>``).
COLLECTION_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("rules",): [
        *_COLLECTION_KEYS,
        _POSITION,
        _t("rule_column", "Product attribute the rule tests, such as TAG.", False),
        _t("relation", "Comparison, such as EQUALS or CONTAINS.", False),
        _t("condition", "Value the attribute is compared with.", False),
        _t(
            "metafield_definition_id",
            "Metafield definition a metafield rule tests; null for other rules.",
        ),
    ],
    ("metafields",): [*_COLLECTION_KEYS, *_metafields("collection")],
    ("products",): [
        *_COLLECTION_KEYS,
        PRODUCT_ID,
        _n("position", "Zero-based position in the collection's order.", False),
    ],
    ("publications",): [*_COLLECTION_KEYS, *_publications("collection")],
}

PRODUCT_REJECT_COLUMNS = _rejects(PRODUCT_ID, "product version")
COLLECTION_REJECT_COLUMNS = _rejects(COLLECTION_ID, "collection version")

PUBLICATION_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    PUBLICATION_ID,
    _t("name", "Publication name, such as Online Store.", False),
    _b("is_auto_publish", "Whether new products are published there by default."),
    _b(
        "supports_future_publishing",
        "Whether a product can be scheduled for publishing there.",
    ),
    _t("catalog_id", "Shopify global ID of the catalog the publication serves."),
    _t("catalog_type", "AppCatalog, MarketCatalog or CompanyLocationCatalog."),
    _t("catalog_title", "Catalog title."),
    _t("catalog_status", "Catalog status, such as ACTIVE."),
    _ts("observed_at", "UTC instant the sweep read the publication.", False),
]
CHANNEL_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    PUBLICATION_ID,
    _t("channel_id", "Shopify global ID of the sales channel.", False),
    _t("name", "Channel name."),
    _t("handle", "Channel handle, such as online_store; some channels have none."),
    _t("app_id", "Shopify global ID of the app that runs the channel."),
    _t("app_title", "Title of the app that runs the channel."),
]
PRODUCT_SEEN_COLUMNS = _seen(PRODUCT_ID, "product")
COLLECTION_SEEN_COLUMNS = _seen(COLLECTION_ID, "collection")
EVIDENCE_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    _t("entity", "What the row covers: products or collections.", False),
    _t("kind", "Run kind: refresh, reextract or sweep.", False),
    _ts("window_start", "Inclusive UTC start of the covered updated_at window.", False),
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
    _n("records_observed", "Complete records the run read."),
    _n("versions_loaded", "Records whose content had changed, loaded as versions."),
    _n("rejects", "Records still rejected after the run, including older rejects."),
    _n("pages", "Source pages the run read."),
    _t("load_ids", "Comma-separated dlt load IDs the run committed."),
    _t("api_version", "Shopify Admin API version the run used.", False),
    _t("query_version", "Fingerprint of the GraphQL query documents used.", False),
    _n("extraction_revision", "Raw contract revision of the run's parser."),
]

DATASET_DESCRIPTION = (
    "Raw Shopify product catalog: the versions of each product and collection "
    "that ingestion read, with complete children, publications and run evidence."
)
# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    PRODUCTS_TABLE: (
        "One row per (shop_id, product_id, updated_at): a product version, loaded "
        "when a run read content that differed from the content last read."
    ),
    "products__tags": "One row per tag of a product version, by position.",
    "products__option_values": "One row per option value of a product version.",
    "products__media": "One row per image, video or 3D model of a product version.",
    "products__metafields": "One row per metafield of a product version.",
    "products__publications": (
        "One row per publication a product version is listed on, published or not."
    ),
    "products__variants": "One row per variant of a product version.",
    "products__variants__selected_options": (
        "One row per option value a variant of a product version selects."
    ),
    "products__variants__metafields": (
        "One row per metafield of a variant of a product version."
    ),
    COLLECTIONS_TABLE: (
        "One row per (shop_id, collection_id, updated_at): a collection version, "
        "loaded when a run read content that differed from the content last read."
    ),
    "collections__rules": "One row per rule of a smart collection version.",
    "collections__metafields": "One row per metafield of a collection version.",
    "collections__products": "One row per product in a collection version, in order.",
    "collections__publications": (
        "One row per publication a collection version is listed on."
    ),
    PUBLICATIONS_TABLE: "One row per publication per full sweep.",
    CHANNELS_TABLE: "One row per sales channel of a publication per full sweep.",
    PRODUCT_SEEN_TABLE: (
        "One row per product: the content hash and time of the last read."
    ),
    COLLECTION_SEEN_TABLE: (
        "One row per collection: the content hash and time of the last read."
    ),
    EVIDENCE_TABLE: (
        "One row per entity per successful run, written after its records load."
    ),
    PRODUCT_REJECTS_TABLE: "One row per product version that failed the contract.",
    COLLECTION_REJECTS_TABLE: (
        "One row per collection version that failed the contract."
    ),
}


def metafield_is_collected(namespace: str) -> bool:
    """Catalog metafields are collected unless the namespace can hold
    credentials or tokens."""
    return not namespace.lower().startswith(EXCLUDED_METAFIELD_PREFIXES)
