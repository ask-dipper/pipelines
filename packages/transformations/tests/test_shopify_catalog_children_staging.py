"""The children of products and collections, and the shop's publications,
come through staging as the latest load read them."""

from pathlib import Path

import pytest

from tests.model_build import rows
from tests.shopify_catalog_fixtures import Rows
from tests.test_shopify_catalog_staging import (
    CASE,
    INVENTORY,
    PRODUCTS,
    SHOP,
    STRAP,
    at,
    build,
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
FRONT = "gid://shopify/Collection/1"
ONLINE = "gid://shopify/Publication/1"


def child(product_id: str, **values: object) -> dict[str, object]:
    return {"shop_id": SHOP, "product_id": product_id, **values}


def in_collection(collection_id: str, **values: object) -> dict[str, object]:
    return {"shop_id": SHOP, "collection_id": collection_id, **values}


def collection(collection_id: str, title: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "collection_id": collection_id,
        "updated_at": at(6),
        "title": title,
        "handle": title.lower(),
        "is_smart": True,
    }


def metafield(number: int, value: str) -> dict[str, object]:
    return {
        "metafield_id": f"gid://shopify/Metafield/{number}",
        "namespace": "custom",
        "key": "material",
        "type": "single_line_text_field",
        "value": value,
    }


def publication(publication_id: str, name: str) -> dict[str, object]:
    return {"shop_id": SHOP, "publication_id": publication_id, "name": name}


def channel(publication_id: str, number: int) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "publication_id": publication_id,
        "channel_id": f"gid://shopify/Channel/{number}",
        "name": f"Channel {number}",
    }


CHILDREN: Rows = {
    "products__tags": [child(CASE, position=0, tag="Leather")],
    "products__option_values": [
        child(
            CASE,
            option_id="gid://shopify/ProductOption/1",
            option_name="Size",
            option_position=1,
            option_value_id="gid://shopify/ProductOptionValue/2",
            option_value="M",
            position=0,
            has_variants=True,
        )
    ],
    "products__media": [
        child(
            CASE,
            media_id="gid://shopify/MediaImage/2",
            position=0,
            media_content_type="IMAGE",
            width=800,
        )
    ],
    "products__metafields": [child(CASE, **metafield(1, "Leather"))],
    "products__publications": [child(CASE, publication_id=ONLINE, is_published=True)],
    "products__variants__metafields": [
        child(
            CASE, variant_id="gid://shopify/ProductVariant/11", **metafield(3, "Brown")
        )
    ],
    "collections": [collection(FRONT, "Front page")],
    "collections__rules": [
        in_collection(
            FRONT, position=0, rule_column="TAG", relation="EQUALS", condition="Leather"
        )
    ],
    "collections__metafields": [in_collection(FRONT, **metafield(5, "Hero"))],
    "collections__products": [
        in_collection(FRONT, product_id=CASE, position=0),
        in_collection(FRONT, product_id=STRAP, position=1),
    ],
    "collections__publications": [
        in_collection(FRONT, publication_id=ONLINE, is_published=True)
    ],
    "publications": [publication(ONLINE, "Online Store")],
    "publications__channels": [channel(ONLINE, 1)],
}


def test_children_collections_and_publications_come_through(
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
    assert staged("publications", "publication_id, name") == [(ONLINE, "Online Store")]
    assert staged("publication_channels", "publication_id, channel_id") == [
        (ONLINE, "gid://shopify/Channel/1")
    ]
