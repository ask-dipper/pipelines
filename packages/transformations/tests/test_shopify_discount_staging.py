"""Discounts and their codes come through staging as the latest load read
them. Each load of discount_ids prunes the discounts Shopify no longer has
from raw; their codes stay there, and staging leaves them out. A code of a
live discount that no discounts window has read yet comes through."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests.model_build import build_sources, rows
from tests.shopify_catalog_fixtures import Rows, write_tables
from tests.shopify_discount_fixtures import DISCOUNT_TABLES

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+path:models/staging/shopify_discounts")
ROOT = Path(__file__).parents[1]
SHOP = "gid://shopify/Shop/1"
KEPT, DELETED, NEW, OLD = (f"gid://shopify/DiscountCodeNode/{n}" for n in (1, 2, 3, 4))
WHEN = datetime(2026, 11, 1, 5, tzinfo=UTC)


def discount(discount_id: str, title: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "discount_id": discount_id,
        "updated_at": WHEN,
        "method": "code",
        "discount_type": "DiscountCodeBasic",
        "title": title,
        "created_at": WHEN,
        "starts_at": WHEN,
    }


def code(number: int, discount_id: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "code_id": f"gid://shopify/DiscountRedeemCode/{number}",
        "discount_id": discount_id,
        "code": f"CODE{number}",
        "created_at": WHEN,
    }


def child(discount_id: str, tag: str) -> dict[str, object]:
    return {"shop_id": SHOP, "discount_id": discount_id, "position": 0, "tag": tag}


RAW: Rows = {
    # A load of discount_ids pruned the deleted discount; a later load of
    # discounts alone read the new one, which that snapshot does not list.
    # The old discount changed before any discounts window, but a code was
    # created for it in one.
    "discounts": [discount(KEPT, "WELCOME"), discount(NEW, "FRESH")],
    "discounts__tags": [child(KEPT, "vip")],
    "discounts__classes": [
        {"shop_id": SHOP, "discount_id": KEPT, "position": 0, "discount_class": "ORDER"}
    ],
    "discounts__buyers": [
        {"shop_id": SHOP, "discount_id": KEPT, "position": 0, "buyer_id": "buyer-1"}
    ],
    "discounts__items": [
        {
            "shop_id": SHOP,
            "discount_id": KEPT,
            "side": "gets",
            "position": 0,
            "item_id": "item-1",
        }
    ],
    "discounts__countries": [
        {"shop_id": SHOP, "discount_id": KEPT, "position": 0, "country_code": "US"}
    ],
    "discounts__metafields": [
        {
            "shop_id": SHOP,
            "discount_id": KEPT,
            "metafield_id": "meta-1",
            "namespace": "custom",
            "key": "campaign",
            "type": "single_line_text_field",
            "value": "fall",
            "created_at": WHEN,
            "updated_at": WHEN,
        }
    ],
    "discount_codes": [code(1, KEPT), code(2, DELETED), code(3, NEW), code(4, OLD)],
    "discount_ids": [
        {"shop_id": SHOP, "discount_id": KEPT},
        {"shop_id": SHOP, "discount_id": OLD},
    ],
}


def test_staging_keeps_what_raw_holds_and_leaves_out_codes_of_pruned_discounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "discounts.duckdb"
    write_tables(raw, "raw_shopify_discounts", DISCOUNT_TABLES, RAW)
    _ = build_sources(
        monkeypatch,
        raw,
        "shopify_discounts",
        namespace="discounts",
    )

    # Staging stores UTC instants without a zone.
    assert rows(
        raw,
        "select discount_id, title, updated_at "
        "from discounts_staging.stg_shopify_discounts__discounts order by 1",
    ) == [
        (KEPT, "WELCOME", WHEN.replace(tzinfo=None)),
        (NEW, "FRESH", WHEN.replace(tzinfo=None)),
    ]
    assert rows(
        raw,
        "select discount_id, tag_position, tag "
        "from discounts_staging.stg_shopify_discounts__discount_tags",
    ) == [(KEPT, 0, "vip")]
    assert rows(
        raw,
        "select code, discount_id "
        "from discounts_staging.stg_shopify_discounts__discount_codes order by 1",
    ) == [("CODE1", KEPT), ("CODE3", NEW), ("CODE4", OLD)]
    # Every other child table's row reaches its model too.
    models = sorted(
        path.stem
        for path in (ROOT / "dbt/models/staging/shopify_discounts").glob("stg_*.sql")
    )
    assert len(models) == 8
    assert [
        model
        for model in models
        if rows(raw, f"select count(*) from discounts_staging.{model}") == [(0,)]
    ] == []
