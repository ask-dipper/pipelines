"""The children of products and collections come through staging at their
record's current version, leaving out records Shopify no longer has; the
shop's publications come through as the latest sweep read them."""

from datetime import datetime
from pathlib import Path

import pytest

from tests.model_build import rows
from tests.shopify_catalog_fixtures import Rows
from tests.test_shopify_catalog_staging import (
    CASE,
    GONE,
    INVENTORY,
    PRODUCTS,
    SHOP,
    STRAP,
    at,
    build,
    seen,
)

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
FRONT, OLD = (f"gid://shopify/Collection/{n}" for n in (1, 2))
ONLINE, POS = (f"gid://shopify/Publication/{n}" for n in (1, 2))


def child(product_id: str, version: datetime, **values: object) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "product_id": product_id,
        "product_updated_at": version,
        **values,
    }


def in_collection(
    collection_id: str, version: datetime, **values: object
) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "collection_id": collection_id,
        "collection_updated_at": version,
        **values,
    }


def collection(collection_id: str, updated: datetime, title: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "collection_id": collection_id,
        "updated_at": updated,
        "title": title,
        "handle": title.lower(),
        "is_smart": True,
        "_observed_at": updated,
        "_batch_id": "run",
        "_extraction_kind": "refresh",
        "_extraction_revision": 1,
        "_query_version": "q",
        "_api_version": "2026-10",
        "content_hash": "hash",
    }


def metafield(number: int, value: str) -> dict[str, object]:
    return {
        "metafield_id": f"gid://shopify/Metafield/{number}",
        "namespace": "custom",
        "key": "material",
        "type": "single_line_text_field",
        "value": value,
    }


def publication(batch: str, publication_id: str, name: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "batch_id": batch,
        "publication_id": publication_id,
        "name": name,
        "observed_at": at(8, 2) if batch == "sweep-old" else at(8, 3),
    }


def channel(batch: str, publication_id: str, number: int) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "batch_id": batch,
        "publication_id": publication_id,
        "channel_id": f"gid://shopify/Channel/{number}",
        "name": f"Channel {number}",
    }


# Each child table has a row of the case's old version, of its current version
# and of the product Shopify no longer has; only the current one comes through.
CHILDREN: Rows = {
    "products__tags": [
        child(CASE, at(1), position=0, tag="old"),
        child(CASE, at(5), position=0, tag="Leather"),
        child(GONE, at(1), position=0, tag="gone"),
    ],
    "products__option_values": [
        child(
            CASE,
            version,
            option_id="gid://shopify/ProductOption/1",
            option_name="Size",
            option_position=1,
            option_value_id=f"gid://shopify/ProductOptionValue/{number}",
            option_value=value,
            position=0,
            has_variants=True,
        )
        for version, number, value in ((at(1), 1, "S"), (at(5), 2, "M"))
    ],
    "products__media": [
        child(
            product_id,
            version,
            media_id=f"gid://shopify/MediaImage/{number}",
            position=0,
            media_content_type="IMAGE",
            width=800,
        )
        for product_id, version, number in (
            (CASE, at(1), 1),
            (CASE, at(5), 2),
            (GONE, at(1), 3),
        )
    ],
    "products__metafields": [
        child(CASE, at(1), **metafield(1, "Canvas")),
        child(CASE, at(5), **metafield(1, "Leather")),
        child(GONE, at(1), **metafield(2, "Gone")),
    ],
    "products__publications": [
        child(CASE, at(1), publication_id=ONLINE, is_published=False),
        child(CASE, at(5), publication_id=ONLINE, is_published=True),
        child(GONE, at(1), publication_id=ONLINE, is_published=True),
    ],
    "products__variants__metafields": [
        child(
            CASE,
            at(5),
            variant_id="gid://shopify/ProductVariant/11",
            **metafield(3, "Brown"),
        ),
        child(
            GONE,
            at(1),
            variant_id="gid://shopify/ProductVariant/13",
            **metafield(4, "Gone"),
        ),
    ],
    # The front page collection has two versions; the old one was last read
    # before the complete collection sweep.
    "collections": [
        collection(FRONT, at(1), "Front"),
        collection(FRONT, at(6), "Front page"),
        collection(OLD, at(1), "Old"),
    ],
    "collection_observations": [
        seen("collection_id", FRONT, at(6), at(9, 4)),
        seen("collection_id", OLD, at(1), at(3)),
    ],
    "collections__rules": [
        in_collection(
            collection_id,
            version,
            position=0,
            rule_column="TAG",
            relation="EQUALS",
            condition=value,
        )
        for collection_id, version, value in (
            (FRONT, at(1), "old"),
            (FRONT, at(6), "Leather"),
            (OLD, at(1), "gone"),
        )
    ],
    "collections__metafields": [
        in_collection(FRONT, at(6), **metafield(5, "Hero")),
        in_collection(OLD, at(1), **metafield(6, "Gone")),
    ],
    "collections__products": [
        in_collection(FRONT, at(1), product_id=STRAP, position=0),
        in_collection(FRONT, at(6), product_id=CASE, position=0),
        in_collection(FRONT, at(6), product_id=STRAP, position=1),
        in_collection(OLD, at(1), product_id=CASE, position=0),
    ],
    "collections__publications": [
        in_collection(FRONT, at(6), publication_id=ONLINE, is_published=True),
        in_collection(OLD, at(1), publication_id=ONLINE, is_published=True),
    ],
    # The point of sale publication is gone by the latest sweep.
    "publications": [
        publication("sweep-old", ONLINE, "Online Store"),
        publication("sweep-old", POS, "Point of Sale"),
        publication("sweep-new", ONLINE, "Online Store"),
    ],
    "publication_channels": [
        channel("sweep-old", ONLINE, 1),
        channel("sweep-old", POS, 2),
        channel("sweep-new", ONLINE, 1),
    ],
}


def test_children_collections_and_publications_are_current(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = build(tmp_path, monkeypatch, {**PRODUCTS, **CHILDREN}, INVENTORY)

    def staged(model: str, columns: str) -> list[tuple[object, ...]]:
        return rows(
            raw,
            f"select {columns} from catalog_staging.stg_shopify_products__{model} "
            f"order by {columns}",
        )

    assert staged("product_tags", "product_id, tag_position, tag") == [
        (CASE, 0, "Leather")
    ]
    assert staged("product_option_values", "option_name, option_value") == [
        ("Size", "M")
    ]
    assert staged("product_media", "media_id, media_position, width") == [
        ("gid://shopify/MediaImage/2", 0, 800)
    ]
    assert staged(
        "product_metafields", "product_id, metafield_key, metafield_value"
    ) == [(CASE, "material", "Leather")]
    assert staged("product_publications", "product_id, is_published") == [(CASE, True)]
    assert staged("variant_metafields", "variant_id, metafield_value") == [
        ("gid://shopify/ProductVariant/11", "Brown")
    ]
    assert staged("collections", "collection_id, title, is_smart") == [
        (FRONT, "Front page", True)
    ]
    assert staged("collection_rules", "collection_id, rule_position, condition") == [
        (FRONT, 0, "Leather")
    ]
    assert staged("collection_metafields", "collection_id, metafield_value") == [
        (FRONT, "Hero")
    ]
    assert staged("collection_products", "product_position, product_id") == [
        (0, CASE),
        (1, STRAP),
    ]
    assert staged("collection_publications", "collection_id, publication_id") == [
        (FRONT, ONLINE)
    ]
    assert staged("publications", "publication_id, name, source_batch_id") == [
        (ONLINE, "Online Store", "sweep-new")
    ]
    assert staged("publication_channels", "publication_id, channel_id") == [
        (ONLINE, "gid://shopify/Channel/1")
    ]
