"""A window's root reads tolerate pages Shopify returns slightly out of
``updated_at`` order, unless the read is capped and must be split."""

from datetime import UTC, datetime
from typing import cast

import pytest

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.jsonvalue import JsonObject
from analytics_ingestion.shopify.load_cycle import Window
from analytics_ingestion.shopify.windows import WindowRoots

END = datetime(2026, 11, 2, tzinfo=UTC)
# codeDiscountNodes sorted by UPDATED_AT has returned a later discount
# before an earlier one: its sort is not the discount's updatedAt.
STAMPS = ("2026-11-01T10:00:05Z", "2026-11-01T10:00:01Z", "2026-11-01T10:00:09Z")


class OnePage:
    """A client that answers every read with the same single page."""

    def __init__(self, stamps: tuple[str, ...]) -> None:
        self.nodes: list[JsonObject] = [
            {"id": str(n), "updatedAt": stamp} for n, stamp in enumerate(stamps)
        ]

    def query(self, document: str, variables: JsonObject, path: str) -> JsonObject:
        del document, variables, path
        return {"things": {"nodes": self.nodes, "pageInfo": {"hasNextPage": False}}}


def roots(cap: int) -> WindowRoots:
    client = cast(ShopifyClient, cast(object, OnePage(STAMPS)))
    return WindowRoots(client, "things", "query", cap=cap)


def test_an_uncapped_read_keeps_every_node_whatever_their_order() -> None:
    [kept] = list(roots(cap=10).read(Window("updated_at", None, END)))

    assert [node["id"] for node in kept] == ["0", "1", "2"]


def test_a_capped_read_out_of_order_cannot_be_split() -> None:
    with pytest.raises(SourceError, match="not sorted"):
        _ = list(roots(cap=3).read(Window("updated_at", None, END)))
