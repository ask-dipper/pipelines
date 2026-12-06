"""The product catalog: every table a snapshot, read whole by each load."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import Metadata, load
from analytics_ingestion.shopify import extract
from analytics_ingestion.shopify.product_source import TABLES, windowed
from tests.customer_fakes import metafield
from tests.duckdb_reads import raw_count, raw_rows
from tests.no_sleep import no_sleep
from tests.product_fakes import (
    FakeCatalogShop,
    collection,
    image,
    product,
    publication,
    variant,
)
from tests.shopify_fakes import SHOP
from tests.source_environment import write_settings

WINDOW = (datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 10, 2, tzinfo=UTC))
DATABASE = "state/shopify_products/local/shopify_products.duckdb"
PRODUCT_1 = "gid://shopify/Product/1"


def run(root: Path, shop: FakeCatalogShop, tables: list[str] | None = None) -> Metadata:
    source = windowed(transport=shop, sleeper=no_sleep)
    return load(source, write_settings(root), WINDOW, tables)


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql, *args)


def count(root: Path, table: str) -> int:
    return raw_count(root / DATABASE, f"raw_shopify_products.{table}")


def test_a_load_keeps_every_record_with_every_child(tmp_path: Path) -> None:
    shop = FakeCatalogShop(page_size=2, child_size=2)
    shop.add(
        product(
            1,
            variants=[
                variant(n, metafields=[metafield(n * 10 + m) for m in range(5)])
                for n in range(11, 16)
            ],
            media=[image(n) for n in range(1, 6)],
            metafields=[
                *[metafield(n, key=f"k{n}") for n in range(1, 8)],
                metafield(8, namespace="secret_keys", key="api"),
            ],
            tags=["cozy", "new"],
        )
    )
    shop.add(product(2))
    shop.add(product(3))
    shop.add(collection(7, products=[1, 2, 3], smart=True))

    report = run(tmp_path, shop)

    assert (
        report["products_rows"],
        report["collections_rows"],
        report["publications_rows"],
    ) == (3, 1, 1)
    # Every table is a snapshot, so the window is passed through untouched.
    assert report["window_start"] == "2026-10-01T00:00:00+00:00"
    assert query(
        tmp_path,
        "select shop_id, title, status, min_variant_price_amount,"
        " price_currency_code, category_name, variant_count"
        " from raw_shopify_products.products where product_id = ?",
        PRODUCT_1,
    ) == [(SHOP, "Blanket", "ACTIVE", Decimal("19.99"), "USD", "Blankets", 5)]
    children = {
        "products__variants": 7,
        "products__variants__metafields": 25,
        "products__variants__selected_options": 7,
        "products__media": 5,
        "products__metafields": 7,
        "products__tags": 4,
        "products__option_values": 3,
        "products__publications": 3,
        "collections__products": 3,
        "collections__rules": 1,
        "collections__publications": 1,
        "collections__metafields": 0,
        "publications__channels": 1,
    }
    assert {table: count(tmp_path, table) for table in children} == children
    # Secret-capable metafields never reach the destination.
    assert query(
        tmp_path,
        "select distinct namespace from raw_shopify_products.products__metafields",
    ) == [("custom",)]
    assert query(
        tmp_path,
        "select product_id, sku, price_amount, inventory_item_id"
        " from raw_shopify_products.products__variants where variant_id = ?",
        "gid://shopify/ProductVariant/11",
    ) == [(PRODUCT_1, "SKU-11", Decimal("19.99"), "gid://shopify/InventoryItem/11")]
    assert query(
        tmp_path,
        "select p.publication_id, p.name, c.channel_id"
        " from raw_shopify_products.publications p"
        " join raw_shopify_products.publications__channels c"
        " using (shop_id, publication_id)",
    ) == [
        (
            "gid://shopify/Publication/1",
            "Online Store",
            "gid://shopify/Channel/1",
        )
    ]


def test_a_later_load_replaces_the_catalog(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1, tags=["cozy"]))
    shop.add(product(2))
    shop.add(collection(7, products=[1, 2]))
    _ = run(tmp_path, shop)

    del shop.products["gid://shopify/Product/2"]
    shop.add(product(1, tags=[]))
    shop.collections.clear()
    shop.publications.append(publication(2, "Shop"))
    _ = run(tmp_path, shop)

    assert query(tmp_path, "select product_id from raw_shopify_products.products") == [
        (PRODUCT_1,)
    ]
    assert count(tmp_path, "products__tags") == 0
    assert count(tmp_path, "collections") == 0
    assert count(tmp_path, "collections__products") == 0
    assert count(tmp_path, "publications") == 2


def test_an_empty_shop_still_has_every_table(tmp_path: Path) -> None:
    report = run(tmp_path, FakeCatalogShop(publications=[]))

    assert report["products_rows"] == 0
    for table in TABLES:
        assert count(tmp_path, table.name) == 0
        for nested in table.nested:
            assert count(tmp_path, nested) == 0


def test_a_catalog_past_the_node_limit_restarts_after_the_last_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Shopify pages at most 25,000 nodes of a connection; a read starts a new
    search after the last ID before it gets there."""
    monkeypatch.setattr(extract, "RESTART_AFTER", 2)
    shop = FakeCatalogShop(page_size=2)
    for number in (5, 1, 4, 2, 3):
        shop.add(product(number))
    for number in (9, 8, 7):
        shop.add(collection(number))

    report = run(tmp_path, shop, ["products", "collections"])

    assert (report["products_rows"], report["collections_rows"]) == (5, 3)
    assert shop.searches == {
        "products": ["id:>0", "id:>2", "id:>4"],
        "collections": ["id:>0", "id:>8"],
    }


def test_a_load_of_one_table_reads_only_it(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1))
    shop.add(collection(7, products=[1]))

    report = run(tmp_path, shop, ["collections"])

    assert report["collections_rows"] == 1
    assert "products_rows" not in report
    assert "products_page" not in shop.calls
    assert "publications" not in shop.calls


def test_a_product_deleted_during_the_read_is_left_out(tmp_path: Path) -> None:
    shop = FakeCatalogShop(child_size=1)
    shop.add(product(1, variants=[variant(11), variant(12)]))
    shop.add(product(2))
    shop.on_follow = lambda fake: fake.products.clear()

    _ = run(tmp_path, shop, ["products"])

    assert query(tmp_path, "select product_id from raw_shopify_products.products") == [
        ("gid://shopify/Product/2",)
    ]


def test_a_product_that_breaks_the_field_contract_fails_the_load(
    tmp_path: Path,
) -> None:
    shop = FakeCatalogShop()
    broken = product(1)
    del broken["handle"]
    shop.add(broken)

    with pytest.raises(PipelineStepFailed, match="handle"):
        _ = run(tmp_path, shop, ["products"])


def test_a_missing_scope_fails_the_load(tmp_path: Path) -> None:
    shop = FakeCatalogShop(scopes=["read_products"])

    with pytest.raises(PipelineStepFailed, match="read_publications"):
        _ = run(tmp_path, shop)
