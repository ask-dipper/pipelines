"""Source-shaped synthetic Shopify catalog fixtures: the raw tables the product
and inventory item staging models read, with every raw column."""

from collections.abc import Mapping
from pathlib import Path

import duckdb

PRODUCT_TABLES: dict[str, dict[str, str]] = {
    "products": {
        "shop_id": "varchar",
        "product_id": "varchar",
        "updated_at": "timestamptz",
        "legacy_id": "varchar",
        "title": "varchar",
        "handle": "varchar",
        "description_html": "varchar",
        "vendor": "varchar",
        "product_type": "varchar",
        "status": "varchar",
        "created_at": "timestamptz",
        "published_at": "timestamptz",
        "template_suffix": "varchar",
        "gift_card_template_suffix": "varchar",
        "is_gift_card": "boolean",
        "has_only_default_variant": "boolean",
        "has_out_of_stock_variants": "boolean",
        "has_variants_requiring_components": "boolean",
        "requires_selling_plan": "boolean",
        "tracks_inventory": "boolean",
        "variant_count": "bigint",
        "media_count": "bigint",
        "online_store_url": "varchar",
        "online_store_preview_url": "varchar",
        "seo_title": "varchar",
        "seo_description": "varchar",
        "category_id": "varchar",
        "category_name": "varchar",
        "category_full_name": "varchar",
        "min_variant_price_amount": "decimal(38, 9)",
        "max_variant_price_amount": "decimal(38, 9)",
        "price_currency_code": "varchar",
        "min_variant_compare_at_price_amount": "decimal(38, 9)",
        "max_variant_compare_at_price_amount": "decimal(38, 9)",
        "compare_at_price_currency_code": "varchar",
        "combined_listing_role": "varchar",
        "featured_media_id": "varchar",
        "_batch_id": "varchar",
        "_observed_at": "timestamptz",
        "_extraction_kind": "varchar",
        "content_hash": "varchar",
        "_query_version": "varchar",
        "_extraction_revision": "bigint",
        "_api_version": "varchar",
    },
    "product_observations": {
        "shop_id": "varchar",
        "product_id": "varchar",
        "updated_at": "timestamptz",
        "_batch_id": "varchar",
        "_observed_at": "timestamptz",
        "_extraction_kind": "varchar",
        "content_hash": "varchar",
    },
    "product_batch_evidence": {
        "shop_id": "varchar",
        "batch_id": "varchar",
        "entity": "varchar",
        "kind": "varchar",
        "window_start": "timestamptz",
        "window_end": "timestamptz",
        "completeness": "varchar",
        "is_full_sweep": "boolean",
        "observed_started_at": "timestamptz",
        "observed_finished_at": "timestamptz",
        "completed_at": "timestamptz",
        "records_observed": "bigint",
        "versions_loaded": "bigint",
        "rejects": "bigint",
        "pages": "bigint",
        "load_ids": "varchar",
        "api_version": "varchar",
        "query_version": "varchar",
        "extraction_revision": "bigint",
    },
    "products__variants": {
        "shop_id": "varchar",
        "product_id": "varchar",
        "product_updated_at": "timestamptz",
        "variant_id": "varchar",
        "legacy_id": "varchar",
        "title": "varchar",
        "display_name": "varchar",
        "sku": "varchar",
        "barcode": "varchar",
        "position": "bigint",
        "price_amount": "decimal(38, 9)",
        "compare_at_price_amount": "decimal(38, 9)",
        "is_taxable": "boolean",
        "inventory_item_id": "varchar",
        "inventory_policy": "varchar",
        "is_available_for_sale": "boolean",
        "requires_components": "boolean",
        "shows_unit_price": "boolean",
        "unit_price_amount": "decimal(38, 9)",
        "unit_price_currency_code": "varchar",
        "unit_price_measured_type": "varchar",
        "unit_price_quantity_value": "decimal(38, 9)",
        "unit_price_quantity_unit": "varchar",
        "unit_price_reference_value": "bigint",
        "unit_price_reference_unit": "varchar",
        "media_id": "varchar",
        "created_at": "timestamptz",
        "updated_at": "timestamptz",
    },
    "products__variants__selected_options": {
        "shop_id": "varchar",
        "product_id": "varchar",
        "product_updated_at": "timestamptz",
        "variant_id": "varchar",
        "position": "bigint",
        "option_name": "varchar",
        "option_value": "varchar",
        "option_value_id": "varchar",
    },
}
INVENTORY_TABLES: dict[str, dict[str, str]] = {
    "inventory_items": {
        "shop_id": "varchar",
        "inventory_item_id": "varchar",
        "updated_at": "timestamptz",
        "shopify_updated_at": "timestamptz",
        "legacy_id": "varchar",
        "variant_id": "varchar",
        "sku": "varchar",
        "tracked": "boolean",
        "requires_shipping": "boolean",
        "unit_cost_amount": "decimal(38, 9)",
        "unit_cost_currency_code": "varchar",
        "country_code_of_origin": "varchar",
        "province_code_of_origin": "varchar",
        "harmonized_system_code": "varchar",
        "weight_value": "decimal(38, 9)",
        "weight_unit": "varchar",
        "created_at": "timestamptz",
        "_batch_id": "varchar",
        "_observed_at": "timestamptz",
        "_extraction_kind": "varchar",
        "content_hash": "varchar",
        "_query_version": "varchar",
        "_extraction_revision": "bigint",
        "_api_version": "varchar",
    },
    "inventory_item_observations": {
        "shop_id": "varchar",
        "inventory_item_id": "varchar",
        "updated_at": "timestamptz",
        "_batch_id": "varchar",
        "_observed_at": "timestamptz",
        "_extraction_kind": "varchar",
        "content_hash": "varchar",
    },
    "inventory_batch_evidence": {
        "shop_id": "varchar",
        "batch_id": "varchar",
        "entity": "varchar",
        "kind": "varchar",
        "window_start": "timestamptz",
        "window_end": "timestamptz",
        "completeness": "varchar",
        "is_full_sweep": "boolean",
        "observed_started_at": "timestamptz",
        "observed_finished_at": "timestamptz",
        "completed_at": "timestamptz",
        "records_observed": "bigint",
        "versions_loaded": "bigint",
        "rejects": "bigint",
        "pages": "bigint",
        "load_ids": "varchar",
        "api_version": "varchar",
        "query_version": "varchar",
        "extraction_revision": "bigint",
    },
}

Rows = Mapping[str, list[Mapping[str, object]]]


def write_tables(
    path: Path, schema: str, tables: Mapping[str, Mapping[str, str]], rows: Rows
) -> None:
    """Create ``schema`` with every table of ``tables`` and insert ``rows``.
    A column a row leaves out is null."""
    with duckdb.connect(str(path)) as db:
        _ = db.execute(f"create schema {schema}")
        for table, columns in tables.items():
            declared = ", ".join(f'"{name}" {kind}' for name, kind in columns.items())
            _ = db.execute(f"create table {schema}.{table} ({declared})")
            for row in rows.get(table, []):
                unknown = set(row) - set(columns)
                assert not unknown, f"{table} has no column {sorted(unknown)}"
                names = ", ".join(f'"{name}"' for name in row)
                marks = ", ".join("?" for _ in row)
                _ = db.execute(
                    f"insert into {schema}.{table} ({names}) values ({marks})",
                    list(row.values()),
                )
