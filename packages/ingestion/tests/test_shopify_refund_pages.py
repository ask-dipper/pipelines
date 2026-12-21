"""Shopify orders: a refund's following child pages are read through
``graphql.follow``, which checks each page answers for that refund."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import override

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.shopify.jsonvalue import JsonObject
from analytics_ingestion.shopify.order_source import windowed
from tests.no_sleep import no_sleep
from tests.shopify_fakes import FakeShop, money, order, refund
from tests.source_environment import write_settings

WINDOW = (datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 10, 1, 0, 10, tzinfo=UTC))


class SwappedRefundPages(FakeShop):
    """A shop whose following pages of a refund's children answer for another
    refund."""

    @override
    def _refund_page(self, query: str, variables: JsonObject) -> JsonObject:
        page = super()._refund_page(query, variables)
        return {**page, "id": "gid://shopify/Refund/8"}


def test_a_refund_page_for_another_refund_fails_the_load(tmp_path: Path) -> None:
    shop = SwappedRefundPages()
    shop.add(order(900, updated="2026-10-01T00:05:00Z", refunds=[refund(7)]))
    shop.refund_children["gid://shopify/Refund/7"] = {
        "refundLineItems": [
            {
                "id": f"gid://shopify/RefundLineItem/{n}",
                "quantity": 1,
                "lineItem": {"id": "gid://shopify/LineItem/1"},
                "subtotalSet": money("0.10"),
                "totalTaxSet": money("0.00"),
            }
            for n in range(30)
        ]
    }
    source = windowed(transport=shop, sleeper=no_sleep)

    with pytest.raises(PipelineStepFailed, match="another identity"):
        _ = load(source, write_settings(tmp_path), WINDOW, ["orders"])
