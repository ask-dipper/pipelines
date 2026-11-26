"""Okendo reviews come through staging renamed, typed and keyed."""

from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+stg_okendo__reviews")
RAW = """
create schema raw_okendo;
create table raw_okendo.reviews as
select key as review_id, 'fixture-user' as subscriber_id,
    product as product_id, 'Original Blanket' as product_name, '456' as variant_id,
    'Grey' as variant_name, status, cast(5 as bigint) as rating, 'Soft' as title,
    'So soft.' as body,
    timestamptz '2026-11-01 08:00:00.250+00' as date_created,
    true as is_recommended, false as is_incentivized, false as contains_profanity,
    'positive' as sentiment, cast(2 as bigint) as helpful_count,
    cast(0 as bigint) as unhelpful_count, cast('["gift"]' as json) as tags,
    cast('[{"type": "image"}]' as json) as media,
    cast(null as json) as attributes_with_rating,
    cast(null as json) as product_attributes, '789' as order__order_id,
    '#1001' as order__order_number, 'A Buyer' as reviewer__name,
    'A.' as reviewer__display_name, 'buyer@example.com' as reviewer__email,
    cast(null as varchar) as reviewer__avatar_url, true as reviewer__is_verified,
    'Verified Buyer' as reviewer__verified_status,
    cast(null as varchar) as reviewer__social_connection,
    'US' as reviewer__location__country__code,
    'United States' as reviewer__location__country__name,
    'UT' as reviewer__location__zone_code, cast(null as json) as reviewer__attributes,
    '<p>Thanks!</p>' as reply__body, 'Thanks!' as reply__raw_body,
    timestamptz '2026-11-02 09:00:00+00' as reply__date_created,
    false as reply__is_private, cast(null as varchar) as reward__type,
    cast(null as varchar) as reward__value,
    cast(null as varchar) as reward__description,
    cast(null as varchar) as reward__integration,
    cast(null as boolean) as reward__is_coupon_upgrade,
    '1795669866.9396026' as _dlt_load_id, key as _dlt_id
from (values ('r1', 'shopify-123', 'approved'), ('r2', 'shopify-x', 'pending'),
    ('r3', 'other-9', 'rejected')) as reviews(key, product, status);
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)
    _ = build_sources(monkeypatch, raw, "okendo", namespace="okendo")


def test_reviews_are_renamed_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "okendo.duckdb"

    build(raw, monkeypatch)

    assert rows(
        raw,
        "select review_id, shopify_product_id, shopify_variant_id, status, rating, "
        "cast(created_at as varchar), typeof(created_at), shopify_order_id, "
        "reviewer_email, cast(replied_at as varchar), tags->>0 "
        "from okendo_staging.stg_okendo__reviews where review_id = 'r1'",
    ) == [
        ("r1", 123, 456, "approved", 5, "2026-11-01 08:00:00.25", "TIMESTAMP")
        + (789, "buyer@example.com", "2026-11-02 09:00:00", "gift")
    ]
    # A product outside Shopify, or an ID that is not a number, has none.
    assert rows(
        raw,
        "select review_id, okendo_product_id, shopify_product_id "
        "from okendo_staging.stg_okendo__reviews where review_id <> 'r1' order by 1",
    ) == [("r2", "shopify-x", None), ("r3", "other-9", None)]


def test_a_repeated_review_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "okendo.duckdb"

    with pytest.raises(RuntimeError, match="unique_stg_okendo__reviews_review_id"):
        build(
            raw,
            monkeypatch,
            "insert into raw_okendo.reviews select * from raw_okendo.reviews "
            "where review_id = 'r1';",
        )
