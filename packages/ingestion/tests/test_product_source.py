"""Product catalog source behavior against the offline fake and DuckDB."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from analytics_ingestion.shopify.client import Budget, ExecutionLimits, ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.jsonvalue import objects
from analytics_ingestion.shopify.load_cycle import Window, content_hash
from analytics_ingestion.shopify.product_parse import parse_product
from analytics_ingestion.shopify.product_queries import PRODUCTS
from analytics_ingestion.shopify.product_source import (
    CatalogReader,
    ProductsRun,
    RunReport,
    load_products,
)
from tests.customer_fakes import metafield
from tests.product_fakes import (
    FakeCatalogShop,
    collection,
    image,
    product,
    product_settings,
    variant,
)
from tests.shopify_fakes import DOMAIN, SHOP, at

START = at("2026-10-01T00:00:00Z")
END = at("2026-10-01T01:00:00Z")
PRODUCT_1 = "gid://shopify/Product/1"


def run(
    root: Path,
    shop: FakeCatalogShop,
    kind: str = "reextract",
    run_id: str = "run-1",
    start: datetime = START,
    end: datetime = END,
) -> RunReport:
    return load_products(
        product_settings(root),
        ProductsRun(run_id, kind, start, end),  # pyright: ignore[reportArgumentType]
        transport=shop,
        sleeper=lambda _: None,
    )


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    with duckdb.connect(
        str(root / "shopify_products.duckdb"),
        read_only=True,
        config={"threads": 1},
    ) as db:
        _ = db.execute("SET TimeZone = 'UTC'")
        return db.execute(sql, args).fetchall()


def count(root: Path, table: str) -> int:
    [(found,)] = query(root, f"select count(*) from shopify_products_raw.{table}")
    assert isinstance(found, int)
    return found


def test_load_keeps_products_and_collections_with_every_child(tmp_path: Path) -> None:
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

    assert (report.products.records, report.collections.records) == (3, 1)
    assert query(
        tmp_path,
        "select title, status, min_variant_price_amount, price_currency_code,"
        " category_name, variant_count, _extraction_kind"
        " from shopify_products_raw.products where product_id = ?",
        PRODUCT_1,
    ) == [("Blanket", "ACTIVE", Decimal("19.99"), "USD", "Blankets", 5, "reextract")]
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
    }
    assert {table: count(tmp_path, table) for table in children} == children
    # Secret-capable metafields never reach the destination.
    assert query(
        tmp_path,
        "select distinct namespace from shopify_products_raw.products__metafields",
    ) == [("custom",)]
    assert query(
        tmp_path,
        "select sku, price_amount, inventory_item_id, product_updated_at"
        " from shopify_products_raw.products__variants where variant_id = ?",
        "gid://shopify/ProductVariant/11",
    ) == [
        (
            "SKU-11",
            Decimal("19.99"),
            "gid://shopify/InventoryItem/11",
            at("2026-10-01T00:30:00Z"),
        )
    ]
    assert query(
        tmp_path,
        "select entity, kind, completeness, is_full_sweep, records_observed"
        " from shopify_products_raw.product_batch_evidence order by entity",
    ) == [
        ("collections", "reextract", "complete", False, 1),
        ("products", "reextract", "complete", False, 3),
    ]


def test_a_new_version_is_kept_beside_the_old_one(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1, variants=[variant(11, price="19.99")]))
    _ = run(tmp_path, shop)

    shop.add(
        product(
            1,
            updated="2026-10-01T00:45:00Z",
            title="Big Blanket",
            variants=[variant(11, price="24.99"), variant(12)],
        )
    )
    _ = run(tmp_path, shop, run_id="run-2")
    # Reading the same version again adds nothing.
    _ = run(tmp_path, shop, run_id="run-3")

    assert query(
        tmp_path,
        "select title, _batch_id from shopify_products_raw.products order by 2",
    ) == [("Blanket", "run-1"), ("Big Blanket", "run-2")]
    assert query(
        tmp_path,
        "select product_updated_at, variant_id, price_amount"
        " from shopify_products_raw.products__variants order by 1, 2",
    ) == [
        (
            at("2026-10-01T00:30:00Z"),
            "gid://shopify/ProductVariant/11",
            Decimal("19.99"),
        ),
        (
            at("2026-10-01T00:45:00Z"),
            "gid://shopify/ProductVariant/11",
            Decimal("24.99"),
        ),
        (
            at("2026-10-01T00:45:00Z"),
            "gid://shopify/ProductVariant/12",
            Decimal("19.99"),
        ),
    ]


def test_refresh_resumes_from_its_cursor(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1))
    shop.add(collection(7, products=[1]))
    _ = run(tmp_path, shop, kind="refresh")

    shop.add(product(2, updated="2026-10-01T01:30:00Z"))
    report = run(
        tmp_path, shop, kind="refresh", run_id="run-2", end=at("2026-10-01T02:00:00Z")
    )

    # The overlap reads product 1 and the collection again without new rows.
    assert report.products.window_start == at("2026-10-01T00:28:00Z")
    assert report.collections.window_start == at("2026-10-01T00:28:00Z")
    assert (report.products.versions, report.collections.versions) == (1, 0)
    assert (count(tmp_path, "products"), count(tmp_path, "collections")) == (2, 1)


def test_sweep_reads_everything_and_shows_deletions(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1, updated="2026-01-01T00:00:00Z"))
    shop.add(product(2))
    shop.add(collection(7, products=[1, 2]))
    _ = run(tmp_path, shop, kind="sweep")

    del shop.products[PRODUCT_1]
    shop.collections["gid://shopify/Collection/7"]["products"] = [
        {"id": "gid://shopify/Product/2"}
    ]
    # Shopify changed this product after the run's end, while the sweep ran.
    shop.add(product(3, updated="2026-10-01T01:30:00Z"))
    report = run(tmp_path, shop, kind="sweep", run_id="run-2")

    assert (report.publications, report.products.records) == (1, 2)
    # The rule in product_model: not seen by the latest complete sweep.
    assert query(
        tmp_path,
        "select p.product_id from shopify_products_raw.product_observations p"
        " where p._observed_at < (select max(e.observed_started_at)"
        " from shopify_products_raw.product_batch_evidence e where e.is_full_sweep"
        " and e.entity = 'products' and e.completeness = 'complete')",
    ) == [(PRODUCT_1,)]
    # A sweep reads membership again without a new collection version.
    assert query(
        tmp_path, "select product_id from shopify_products_raw.collections__products"
    ) == [("gid://shopify/Product/2",)]
    assert query(
        tmp_path,
        "select batch_id, name, catalog_type from shopify_products_raw.publications"
        " order by 1",
    ) == [
        ("run-1", "Online Store", "AppCatalog"),
        ("run-2", "Online Store", "AppCatalog"),
    ]
    assert count(tmp_path, "publication_channels") == 2


def test_a_broken_product_is_rejected_until_a_refresh_reads_it_whole(
    tmp_path: Path,
) -> None:
    shop = FakeCatalogShop()
    broken = product(1)
    del broken["handle"]
    shop.add(broken)
    shop.add(product(2))

    report = run(tmp_path, shop, kind="refresh")

    assert (report.products.records, report.products.open_rejects) == (1, 1)
    assert query(
        tmp_path,
        "select product_id, error from shopify_products_raw.shopify_product_rejects",
    ) == [(PRODUCT_1, "contract: Expected nonempty string: handle")]
    assert query(
        tmp_path,
        "select completeness, rejects from shopify_products_raw.product_batch_evidence"
        " where entity = 'products'",
    ) == [("partial", 1)]

    shop.add(product(1))
    fixed = run(
        tmp_path, shop, kind="refresh", run_id="run-2", end=at("2026-10-01T02:00:00Z")
    )

    assert (fixed.products.rereads, fixed.products.open_rejects) == (1, 0)
    assert count(tmp_path, "products") == 2


def reader(shop: FakeCatalogShop) -> CatalogReader:
    client = ShopifyClient(
        DOMAIN, "fixture-token", Budget(ExecutionLimits(), sleeper=lambda _: None), shop
    )
    return CatalogReader(client, SHOP, PRODUCTS, parse_product)


def test_product_content_hash_ignores_only_time_changes() -> None:
    # Exercise the real parsed shape, including its versioned children. The
    # shared cycle tests separately prove equal hashes do not add stored rows.
    shop = FakeCatalogShop()
    hashes: list[str] = []
    for updated, price in (
        ("2026-10-01T00:20:00Z", "20.00"),
        ("2026-10-01T00:50:00Z", "20.00"),
        ("2026-10-01T00:50:00Z", "21.00"),
    ):
        shop.add(product(1, updated=updated, variants=[variant(11, price=price)]))
        [row] = [
            row
            for page in reader(shop).read(Window("updated_at", START, END))
            for row, _ in page
        ]
        assert row["updated_at"] == at(updated)
        hashes.append(content_hash(row))
    assert hashes[0] == hashes[1]
    assert hashes[1] != hashes[2]


def test_a_product_deleted_during_the_read_is_skipped(tmp_path: Path) -> None:
    shop = FakeCatalogShop(child_size=1)
    shop.add(product(1, variants=[variant(11), variant(12)]))
    shop.add(product(2))
    shop.on_follow = lambda fake: fake.products.clear()

    report = run(tmp_path, shop)

    assert (report.products.records, report.products.moved) == (1, 1)
    # A disappearing parent must also mark persisted coverage partial.
    assert query(
        tmp_path,
        "select completeness from shopify_products_raw.product_batch_evidence"
        " where entity = 'products'",
    ) == [("partial",)]


def test_a_missing_scope_stops_the_run(tmp_path: Path) -> None:
    shop = FakeCatalogShop(scopes=["read_products"])

    with pytest.raises(SourceError, match="read_publications"):
        _ = run(tmp_path, shop)


def test_a_product_changed_during_the_read_is_read_as_its_new_version() -> None:
    shop = FakeCatalogShop(child_size=1)
    shop.add(product(1, variants=[variant(11), variant(12)]))

    def change(fake: FakeCatalogShop) -> None:
        fake.on_follow = None
        fake.add(
            product(
                1,
                updated="2026-10-01T00:50:00Z",
                variants=[variant(11, price="20.00"), variant(12, price="99.00")],
            )
        )

    shop.on_follow = change

    catalog = reader(shop)
    [row] = [
        row
        for page in catalog.read(Window("updated_at", START, END))
        for row, _ in page
    ]

    assert (catalog.tally().records, catalog.tally().moved) == (1, 0)
    assert row["updated_at"] == at("2026-10-01T00:50:00Z")
    assert [
        (child["product_updated_at"], child["price_amount"])
        for child in objects(row["variants"], "variants")
    ] == [
        (at("2026-10-01T00:50:00Z"), Decimal("20.00")),
        (at("2026-10-01T00:50:00Z"), Decimal("99.00")),
    ]


def test_a_sweep_closes_the_reject_of_a_deleted_product(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    broken = product(1)
    del broken["handle"]
    shop.add(broken)
    shop.add(product(2))
    evidence = (
        "select completeness from shopify_products_raw.product_batch_evidence"
        " where entity = 'products' order by completed_at"
    )

    rejected = run(tmp_path, shop, kind="sweep")

    assert rejected.products.open_rejects == 1
    assert query(tmp_path, evidence) == [("partial",)]

    del shop.products[PRODUCT_1]
    refreshed = run(tmp_path, shop, kind="refresh", run_id="run-2")
    swept = run(tmp_path, shop, kind="sweep", run_id="run-3")

    assert (refreshed.products.open_rejects, swept.products.open_rejects) == (1, 0)
    assert query(tmp_path, evidence) == [("partial",), ("partial",), ("complete",)]
