"""Products, variants and inventory items come through staging at their
current version, with a flag for records Shopify no longer has."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from tests.model_build import build_sources, rows
from tests.shopify_catalog_fixtures import PRODUCT_TABLES, Rows, write_tables
from tests.shopify_inventory_fixtures import INVENTORY_TABLES

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_shopify_products__products",
    "+stg_shopify_products__variants",
    "+stg_shopify_products__variant_options",
    "+stg_shopify_products__product_tags",
    "+stg_shopify_products__product_option_values",
    "+stg_shopify_products__product_media",
    "+stg_shopify_products__product_metafields",
    "+stg_shopify_products__product_publications",
    "+stg_shopify_products__variant_metafields",
    "+stg_shopify_products__collections",
    "+stg_shopify_products__collection_rules",
    "+stg_shopify_products__collection_metafields",
    "+stg_shopify_products__collection_products",
    "+stg_shopify_products__collection_publications",
    "+stg_shopify_products__publications",
    "+stg_shopify_products__publication_channels",
    # Every inventory model builds with the inventory source.
    "+path:models/staging/shopify_inventory",
)
SHOP = "gid://shopify/Shop/1"
CASE, STRAP, GONE = (f"gid://shopify/Product/{n}" for n in (1, 2, 3))
ITEM, OLD_ITEM = (f"gid://shopify/InventoryItem/{n}" for n in (1, 2))


def at(hour: int, day: int = 1) -> datetime:
    return datetime(2026, 11, day, hour, tzinfo=UTC)


def product(product_id: str, updated: datetime, title: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "product_id": product_id,
        "updated_at": updated,
        "title": title,
        "handle": title.lower(),
        "status": "ACTIVE",
        "product_type": "",
        "price_currency_code": "USD",
        "created_at": at(0),
        "_observed_at": updated,
        "_batch_id": "run",
        "_extraction_kind": "refresh",
        "_extraction_revision": 1,
        "_query_version": "q",
        "_api_version": "2026-10",
        "content_hash": "hash",
    }


def seen(key: str, record: str, updated: datetime, last: datetime) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        key: record,
        "updated_at": updated,
        "content_hash": "hash",
        "_observed_at": last,
        "_batch_id": "run",
        "_extraction_kind": "sweep",
    }


def sweep(entity: str, started: datetime, completeness: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "batch_id": f"sweep-{started:%d%H}",
        "entity": entity,
        "kind": "sweep",
        "is_full_sweep": True,
        "completeness": completeness,
        "observed_started_at": started,
        "window_start": at(0),
        "window_end": started,
        "api_version": "2026-10",
        "query_version": "q",
    }


def variant(number: int, product_id: str, version: datetime) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "product_id": product_id,
        "product_updated_at": version,
        "variant_id": f"gid://shopify/ProductVariant/{number}",
        "title": "Default Title",
        "sku": f"SKU-{number}",
        "position": 1,
        "price_amount": Decimal("19.50"),
        "inventory_item_id": ITEM,
        "created_at": at(0),
        "updated_at": version,
    }


def option(number: int, product_id: str, version: datetime) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "product_id": product_id,
        "product_updated_at": version,
        "variant_id": f"gid://shopify/ProductVariant/{number}",
        "position": 1,
        "option_name": "Size",
        "option_value": "M",
        "option_value_id": "gid://shopify/ProductOptionValue/1",
    }


def item(item_id: str, updated: datetime, cost: str | None) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "inventory_item_id": item_id,
        "updated_at": updated,
        "shopify_updated_at": updated,
        "created_at": at(0),
        "variant_id": "gid://shopify/ProductVariant/11",
        "sku": "SKU-11",
        "unit_cost_amount": None if cost is None else Decimal(cost),
        "unit_cost_currency_code": None if cost is None else "USD",
        "requires_shipping": True,
        "tracked": True,
        "_observed_at": updated,
        "_batch_id": "run",
        "_extraction_kind": "sweep",
        "_extraction_revision": 1,
        "_query_version": "q",
        "_api_version": "2026-10",
        "content_hash": "hash",
    }


# The case has two versions and was read by the last complete sweep. The strap
# was read by it too. The third product was last read before it.
PRODUCTS: Rows = {
    "products": [
        product(CASE, at(1), "Case"),
        product(CASE, at(5), "Case v2"),
        product(STRAP, at(2), "Strap"),
        product(GONE, at(1), "Gone"),
    ],
    "product_observations": [
        seen("product_id", CASE, at(5), at(9, 2)),
        seen("product_id", STRAP, at(2), at(9, 2)),
        seen("product_id", GONE, at(1), at(3)),
    ],
    "product_batch_evidence": [
        sweep("products", at(8, 2), "complete"),
        # Neither a later partial sweep nor another entity's sweep counts.
        sweep("products", at(8, 3), "partial"),
        sweep("collections", at(8, 4), "complete"),
    ],
    "products__variants": [
        variant(10, CASE, at(1)),
        variant(11, CASE, at(5)),
        variant(12, CASE, at(5)),
        variant(13, GONE, at(1)),
    ],
    "products__variants__selected_options": [
        option(10, CASE, at(1)),
        option(11, CASE, at(5)),
        option(13, GONE, at(1)),
    ],
}
INVENTORY: Rows = {
    "inventory_items": [
        item(ITEM, at(1), "4.00"),
        item(ITEM, at(6), "4.50"),
        item(OLD_ITEM, at(1), None),
    ],
    "inventory_item_observations": [
        seen("inventory_item_id", ITEM, at(6), at(9, 2)),
        seen("inventory_item_id", OLD_ITEM, at(1), at(3)),
    ],
    "inventory_batch_evidence": [sweep("inventoryItems", at(8, 2), "complete")],
}


def build(
    root: Path, monkeypatch: pytest.MonkeyPatch, products: Rows, inventory: Rows
) -> Path:
    """Build both sources through the model gates: the manifest checks, every
    test, and declared column types against the built ones."""
    raw = root / "catalog.duckdb"
    write_tables(raw, "raw_products", PRODUCT_TABLES, products)
    write_tables(raw, "raw_inventory", INVENTORY_TABLES, inventory)
    _ = build_sources(
        monkeypatch,
        raw,
        "shopify_products",
        "shopify_inventory",
        namespace="catalog",
        datasets={
            "SHOPIFY_PRODUCTS_DATASET": "raw_products",
            "SHOPIFY_INVENTORY_DATASET": "raw_inventory",
        },
    )
    return raw


def test_each_record_is_its_current_version_and_deleted_ones_are_left_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = build(tmp_path, monkeypatch, PRODUCTS, INVENTORY)

    # Staging keeps the raw values: the blank product type is not made null.
    assert rows(
        raw,
        "select product_id, title, product_type, updated_at "
        "from catalog_staging.stg_shopify_products__products order by product_id",
    ) == [
        (CASE, "Case v2", "", datetime(2026, 11, 1, 5)),  # noqa: DTZ001  # staging stores UTC instants without a zone
        (STRAP, "Strap", "", datetime(2026, 11, 1, 2)),  # noqa: DTZ001  # staging stores UTC instants without a zone
    ]
    # Raw keeps the product Shopify no longer has.
    assert rows(
        raw, f"select count(*) from raw_products.products where product_id = '{GONE}'"
    ) == [(1,)]
    # Only the current version's variants and options, and none of the product
    # Shopify no longer has; the title stays as read.
    assert rows(
        raw,
        "select variant_id, product_id, title, sku, variant_position, price_amount, "
        "price_currency_code, inventory_item_id "
        "from catalog_staging.stg_shopify_products__variants order by variant_id",
    ) == [
        (
            f"gid://shopify/ProductVariant/{number}",
            CASE,
            "Default Title",
            f"SKU-{number}",
            1,
            Decimal("19.5"),
            "USD",
            ITEM,
        )
        for number in (11, 12)
    ]
    assert rows(
        raw,
        "select variant_id, option_position, option_name, option_value "
        "from catalog_staging.stg_shopify_products__variant_options",
    ) == [("gid://shopify/ProductVariant/11", 1, "Size", "M")]
    # An item without a recorded cost keeps a null cost, not zero.
    assert rows(
        raw,
        "select inventory_item_id, variant_id, sku, unit_cost_amount, "
        "unit_cost_currency_code "
        "from catalog_staging.stg_shopify_inventory__inventory_items "
        "order by inventory_item_id",
    ) == [
        (ITEM, "gid://shopify/ProductVariant/11", "SKU-11", Decimal("4.5"), "USD"),
    ]


def test_nothing_is_left_out_until_a_complete_sweep(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a sweep that read everything can show a record is gone."""
    products: Rows = {
        **PRODUCTS,
        "product_batch_evidence": [sweep("products", at(8, 3), "partial")],
    }
    inventory: Rows = {**INVENTORY, "inventory_batch_evidence": []}

    raw = build(tmp_path, monkeypatch, products, inventory)

    assert rows(
        raw,
        "select product_id from catalog_staging.stg_shopify_products__products "
        "order by product_id",
    ) == [(CASE,), (STRAP,), (GONE,)]
    assert rows(
        raw,
        "select variant_id from catalog_staging.stg_shopify_products__variants "
        "order by variant_id",
    ) == [(f"gid://shopify/ProductVariant/{number}",) for number in (11, 12, 13)]
    assert rows(
        raw,
        "select inventory_item_id "
        "from catalog_staging.stg_shopify_inventory__inventory_items "
        "order by inventory_item_id",
    ) == [(ITEM,), (OLD_ITEM,)]
