"""Discounts and their codes come through staging as the latest load read
them, leaving out the discounts Shopify no longer has."""

from datetime import UTC, datetime
from pathlib import Path

import pytest

from tests.model_build import build_sources, rows
from tests.shopify_catalog_fixtures import Rows, write_tables
from tests.shopify_discount_fixtures import DISCOUNT_TABLES

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+path:models/staging/shopify_discounts")
SHOP = "gid://shopify/Shop/1"
KEPT, DELETED = (f"gid://shopify/DiscountCodeNode/{n}" for n in (1, 2))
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
    "discounts": [discount(KEPT, "WELCOME"), discount(DELETED, "GONE")],
    "discounts__tags": [child(KEPT, "vip"), child(DELETED, "old")],
    "discount_codes": [code(1, KEPT), code(2, DELETED)],
    # The snapshot of discounts Shopify has now no longer lists the second.
    "discount_ids": [{"shop_id": SHOP, "discount_id": KEPT}],
}


def test_staging_leaves_out_deleted_discounts_and_their_codes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "discounts.duckdb"
    write_tables(raw, "raw_discounts", DISCOUNT_TABLES, RAW)
    _ = build_sources(
        monkeypatch,
        raw,
        "shopify_discounts",
        namespace="discounts",
        datasets={"SHOPIFY_DISCOUNTS_DATASET": "raw_discounts"},
    )

    assert rows(
        raw,
        "select discount_id, title, updated_at "
        "from discounts_staging.stg_shopify_discounts__discounts",
    ) == [(KEPT, "WELCOME", datetime(2026, 11, 1, 5))]  # noqa: DTZ001  # staging stores UTC instants without a zone
    assert rows(
        raw,
        "select discount_id, tag_position, tag "
        "from discounts_staging.stg_shopify_discounts__discount_tags",
    ) == [(KEPT, 0, "vip")]
    assert rows(
        raw,
        "select code, discount_id "
        "from discounts_staging.stg_shopify_discounts__discount_codes",
    ) == [("CODE1", KEPT)]
