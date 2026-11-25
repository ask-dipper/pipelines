"""Raw product catalog contract: table and column declarations.

Physical tables in the product dataset (``SHOPIFY_PRODUCTS_DATASET``):

==========================================  ==================================
Table                                       Content
==========================================  ==================================
``products``                                One row per product
``products__tags``                          Tags, original values
``products__option_values``                 Option values, with their option
``products__media``                         Images, videos and 3D models
``products__metafields``                    Metafield values
``products__publications``                  Publications the product is on
``products__variants``                      Variants of the product
``products__variants__selected_options``    Option values a variant selects
``products__variants__metafields``          Variant metafield values
``collections``                             One row per collection
``collections__rules``                      Rules of a smart collection
``collections__metafields``                 Metafield values
``collections__products``                   Products in the collection
``collections__publications``               Publications the collection is on
``publications``                            One row per publication
``publications__channels``                  Channels of those publications
==========================================  ==================================

Every table is a snapshot: each load reads the whole catalog and replaces
it, so the tables hold what Shopify has now and a deleted record is gone.
Every child row carries the keys of its record; consumers never need dlt's
``_dlt_*`` keys.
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

PRODUCTS_TABLE = "products"
COLLECTIONS_TABLE = "collections"
PUBLICATIONS_TABLE = "publications"

PRODUCT_ID = text("product_id", "Shopify global ID of the product.", False)
COLLECTION_ID = text("collection_id", "Shopify global ID of the collection.", False)
VARIANT_ID = text("variant_id", "Shopify global ID of the variant.", False)
PUBLICATION_ID = text("publication_id", "Shopify global ID of the publication.", False)


def _publications(owner: str) -> list[Column]:
    return [
        PUBLICATION_ID,
        boolean("is_published", f"Whether the {owner} is published there now.", False),
        timestamp(
            "published_at",
            f"UTC instant the {owner} was or will be published there.",
        ),
    ]


PRODUCT_COLUMNS = [
    SHOP_ID,
    PRODUCT_ID,
    timestamp("updated_at", "UTC instant Shopify last changed the product.", False),
    text("legacy_id", "Numeric product ID shown in Shopify admin URLs."),
    text("title", "Product title.", False),
    text("handle", "URL handle of the product.", False),
    text("description_html", "Product description as HTML."),
    text("vendor", "Vendor name; empty when none is set."),
    text("product_type", "Merchant-defined product type; empty when none is set."),
    text("status", "ACTIVE, ARCHIVED, DRAFT or UNLISTED.", False),
    timestamp("created_at", "UTC instant Shopify created the product.", False),
    timestamp(
        "published_at", "UTC instant the product was published to the online store."
    ),
    text("template_suffix", "Theme template suffix of the product page."),
    text("gift_card_template_suffix", "Theme template suffix for a gift card."),
    boolean("is_gift_card", "Whether the product is a gift card."),
    boolean("has_only_default_variant", "Whether the product has no real options."),
    boolean("has_out_of_stock_variants", "Whether any variant is out of stock."),
    boolean(
        "has_variants_requiring_components",
        "Whether any variant is a bundle that needs components.",
    ),
    boolean("requires_selling_plan", "Whether the product sells only by subscription."),
    boolean("tracks_inventory", "Whether Shopify tracks stock for the product."),
    integer("variant_count", "Shopify's count of the product's variants."),
    integer("media_count", "Shopify's count of the product's media."),
    text("online_store_url", "Online store URL; null when not published there."),
    text("online_store_preview_url", "Online store preview URL."),
    text("seo_title", "Search engine title."),
    text("seo_description", "Search engine description."),
    text("category_id", "Shopify global ID of the standard product category."),
    text("category_name", "Name of the standard product category."),
    text("category_full_name", "Full path of the standard product category."),
    decimal("min_variant_price_amount", "Lowest variant price in the shop currency."),
    decimal("max_variant_price_amount", "Highest variant price in the shop currency."),
    text("price_currency_code", "Currency of the variant price range."),
    decimal(
        "min_variant_compare_at_price_amount",
        "Lowest variant compare-at price; null when no variant has one.",
    ),
    decimal(
        "max_variant_compare_at_price_amount",
        "Highest variant compare-at price; null when no variant has one.",
    ),
    text("compare_at_price_currency_code", "Currency of the compare-at price range."),
    text("combined_listing_role", "PARENT or CHILD of a combined listing, or null."),
    text("featured_media_id", "Shopify global ID of the featured media."),
]

_PRODUCT_KEYS = [SHOP_ID, PRODUCT_ID]
_VARIANT_KEYS = [*_PRODUCT_KEYS, VARIANT_ID]

# Child path under the products root -> columns (``products__<path>``).
PRODUCT_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tags",): [
        *_PRODUCT_KEYS,
        POSITION,
        text("tag", "Product tag as entered.", False),
    ],
    ("option_values",): [
        *_PRODUCT_KEYS,
        text("option_id", "Shopify global ID of the option, such as Size.", False),
        text("option_name", "Option name.", False),
        integer("option_position", "One-based position of the option.", False),
        text("option_value_id", "Shopify global ID of the option value.", False),
        text("option_value", "Option value, such as Large.", False),
        integer("position", "Zero-based position of the value in its option.", False),
        boolean("has_variants", "Whether any variant uses the value."),
    ],
    ("media",): [
        *_PRODUCT_KEYS,
        text("media_id", "Shopify global ID of the media.", False),
        POSITION,
        text("media_content_type", "IMAGE, VIDEO, EXTERNAL_VIDEO or MODEL_3D.", False),
        text("status", "Media processing status, such as READY."),
        text("alt_text", "Alternative text."),
        text("source_url", "URL of the image, or of the original video or model."),
        text("preview_image_url", "URL of the preview image."),
        integer("width", "Width in pixels of the image or preview image."),
        integer("height", "Height in pixels of the image or preview image."),
    ],
    ("metafields",): [*_PRODUCT_KEYS, *metafield_columns("product")],
    ("publications",): [*_PRODUCT_KEYS, *_publications("product")],
    ("variants",): [
        *_VARIANT_KEYS,
        text("legacy_id", "Numeric variant ID shown in Shopify admin URLs."),
        text("title", "Variant title, built from its option values.", False),
        text("display_name", "Product title and variant title together."),
        text("sku", "Stock keeping unit."),
        text("barcode", "Barcode, such as a UPC or ISBN."),
        integer("position", "One-based position of the variant in the product.", False),
        decimal("price_amount", "Price in the shop currency.", False),
        decimal("compare_at_price_amount", "Compare-at price in the shop currency."),
        boolean("is_taxable", "Whether tax is charged on the variant."),
        text("inventory_item_id", "Shopify global ID of the inventory item.", False),
        text("inventory_policy", "DENY or CONTINUE selling when out of stock."),
        boolean("is_available_for_sale", "Whether the variant can be bought."),
        boolean("requires_components", "Whether the variant is a bundle."),
        boolean("shows_unit_price", "Whether the store shows a unit price."),
        decimal("unit_price_amount", "Price per reference unit."),
        text("unit_price_currency_code", "Currency of unit_price_amount."),
        text("unit_price_measured_type", "VOLUME, WEIGHT, LENGTH, AREA or COUNT."),
        decimal("unit_price_quantity_value", "Quantity of product the variant holds."),
        text("unit_price_quantity_unit", "Unit of unit_price_quantity_value."),
        integer("unit_price_reference_value", "Quantity the unit price refers to."),
        text("unit_price_reference_unit", "Unit of unit_price_reference_value."),
        text("media_id", "Shopify global ID of the variant's first media."),
        timestamp("created_at", "UTC instant Shopify created the variant.", False),
        timestamp("updated_at", "UTC instant Shopify last changed the variant.", False),
    ],
    ("variants", "selected_options"): [
        *_VARIANT_KEYS,
        POSITION,
        text("option_name", "Option name, such as Size.", False),
        text("option_value", "Value the variant selects, such as Large.", False),
        text("option_value_id", "Shopify global ID of the option value.", False),
    ],
    ("variants", "metafields"): [*_VARIANT_KEYS, *metafield_columns("variant")],
}

COLLECTION_COLUMNS = [
    SHOP_ID,
    COLLECTION_ID,
    timestamp("updated_at", "UTC instant Shopify last changed the collection.", False),
    text("legacy_id", "Numeric collection ID shown in Shopify admin URLs."),
    text("title", "Collection title.", False),
    text("handle", "URL handle of the collection.", False),
    text("description_html", "Collection description as HTML."),
    text("sort_order", "How products are ordered, such as MANUAL or BEST_SELLING."),
    text("template_suffix", "Theme template suffix of the collection page."),
    text("seo_title", "Search engine title."),
    text("seo_description", "Search engine description."),
    text("image_url", "URL of the collection image."),
    text("image_alt_text", "Alternative text of the collection image."),
    boolean(
        "is_smart", "Whether rules, not a manual list, choose the products.", False
    ),
    boolean(
        "are_rules_disjunctive",
        "Whether a product matching any rule is included; null without rules.",
    ),
    integer("product_count", "Shopify's count of products in the collection."),
    timestamp("created_at", "UTC instant Shopify created the collection."),
]

_COLLECTION_KEYS = [SHOP_ID, COLLECTION_ID]

# Child path under the collections root -> columns (``collections__<path>``).
COLLECTION_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("rules",): [
        *_COLLECTION_KEYS,
        POSITION,
        text("rule_column", "Product attribute the rule tests, such as TAG.", False),
        text("relation", "Comparison, such as EQUALS or CONTAINS.", False),
        text("condition", "Value the attribute is compared with.", False),
        text(
            "metafield_definition_id",
            "Metafield definition a metafield rule tests; null for other rules.",
        ),
    ],
    ("metafields",): [*_COLLECTION_KEYS, *metafield_columns("collection")],
    ("products",): [
        *_COLLECTION_KEYS,
        PRODUCT_ID,
        integer("position", "Zero-based position in the collection's order.", False),
    ],
    ("publications",): [*_COLLECTION_KEYS, *_publications("collection")],
}

PUBLICATION_COLUMNS = [
    SHOP_ID,
    PUBLICATION_ID,
    text("name", "Publication name, such as Online Store.", False),
    boolean("is_auto_publish", "Whether new products are published there by default."),
    boolean(
        "supports_future_publishing",
        "Whether a product can be scheduled for publishing there.",
    ),
    text("catalog_id", "Shopify global ID of the catalog the publication serves."),
    text("catalog_type", "AppCatalog, MarketCatalog or CompanyLocationCatalog."),
    text("catalog_title", "Catalog title."),
    text("catalog_status", "Catalog status, such as ACTIVE."),
]
# Child path under the publications root -> columns.
PUBLICATION_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("channels",): [
        SHOP_ID,
        PUBLICATION_ID,
        text("channel_id", "Shopify global ID of the sales channel.", False),
        text("name", "Channel name."),
        text(
            "handle", "Channel handle, such as online_store; some channels have none."
        ),
        text("app_id", "Shopify global ID of the app that runs the channel."),
        text("app_title", "Title of the app that runs the channel."),
    ]
}

TABLES: Tables = {
    PRODUCTS_TABLE: PRODUCT_COLUMNS,
    **nested(PRODUCTS_TABLE, PRODUCT_NESTED_TABLES),
    COLLECTIONS_TABLE: COLLECTION_COLUMNS,
    **nested(COLLECTIONS_TABLE, COLLECTION_NESTED_TABLES),
    PUBLICATIONS_TABLE: PUBLICATION_COLUMNS,
    **nested(PUBLICATIONS_TABLE, PUBLICATION_NESTED_TABLES),
}

DATASET_DESCRIPTION = (
    "Raw Shopify product catalog: every product, collection and publication "
    "Shopify has now, with complete children, replaced by each load."
)
# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    PRODUCTS_TABLE: "One row per (shop_id, product_id): each product Shopify has.",
    "products__tags": "One row per tag of a product, by position.",
    "products__option_values": "One row per option value of a product.",
    "products__media": "One row per image, video or 3D model of a product.",
    "products__metafields": "One row per metafield of a product.",
    "products__publications": (
        "One row per publication a product is listed on, published or not."
    ),
    "products__variants": "One row per variant of a product.",
    "products__variants__selected_options": (
        "One row per option value a variant selects."
    ),
    "products__variants__metafields": "One row per metafield of a variant.",
    COLLECTIONS_TABLE: (
        "One row per (shop_id, collection_id): each collection Shopify has."
    ),
    "collections__rules": "One row per rule of a smart collection.",
    "collections__metafields": "One row per metafield of a collection.",
    "collections__products": "One row per product in a collection, in order.",
    "collections__publications": ("One row per publication a collection is listed on."),
    PUBLICATIONS_TABLE: (
        "One row per (shop_id, publication_id): each publication of the shop."
    ),
    "publications__channels": "One row per sales channel of a publication.",
}
