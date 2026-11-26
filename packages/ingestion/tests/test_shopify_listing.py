"""Shopify listings sorted by ID, which Shopify does not keep strictly numeric."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field

import pytest

from analytics_ingestion.shopify import extract
from analytics_ingestion.shopify.client import (
    Budget,
    ExecutionLimits,
    HttpResponse,
    ShopifyClient,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import listing
from analytics_ingestion.shopify.jsonvalue import JsonObject
from tests.no_sleep import no_sleep
from tests.shopify_fakes import graphql_post

DOCUMENT = (
    "query($search: String!, $after: String) { orders(first: 3, after: $after, "
    "query: $search, sortKey: ID) { nodes { id } pageInfo { hasNextPage endCursor } } }"
)


@dataclass
class SortedById:
    """Orders served in Shopify's ``sortKey: ID`` order, ``ids``, which can
    put an ID after a larger one. ``id:>N`` keeps that order, and a cursor is
    the position after the last node of a page within its search."""

    ids: list[int]
    size: int = 3
    endless: bool = False
    searches: list[str] = field(default_factory=list[str])
    pages: int = 0

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        del url, headers, timeout
        return graphql_post(body, self._route)

    def _route(self, query: str, variables: JsonObject) -> JsonObject:
        del query
        self.pages += 1
        search = str(variables["search"])
        after = variables.get("after")
        if after is None:
            self.searches.append(search)
        match = re.fullmatch(r"id:>([0-9]+)", search)
        assert match is not None
        matching = [n for n in self.ids if n > int(match[1])]
        start = 0 if after is None or self.endless else int(str(after))
        page = matching[start : start + self.size]
        more = self.endless or start + self.size < len(matching)
        return {
            "orders": {
                "nodes": [{"id": f"gid://shopify/Order/{n}"} for n in page],
                "pageInfo": {
                    "hasNextPage": more,
                    "endCursor": f"page{self.pages}"
                    if self.endless
                    else str(start + self.size),
                },
            }
        }


def read(shop: SortedById) -> list[int]:
    budget = Budget(ExecutionLimits(), sleeper=no_sleep)
    client = ShopifyClient("fixture.myshopify.com", "fixture", budget, shop)
    return [
        int(str(node["id"]).rsplit("/", 1)[-1])
        for node in listing(client, DOCUMENT, "orders", "")
    ]


def test_every_order_is_read_once_when_ids_come_out_of_order() -> None:
    # 40 before 30 inside a page; 70 then 60 across the page boundary.
    shop = SortedById([10, 40, 30, 50, 70, 60, 80, 90])

    assert read(shop) == [10, 40, 30, 50, 70, 60, 80, 90]
    assert shop.searches == ["id:>0"]


def test_a_new_search_overlaps_the_last_so_no_order_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(extract, "RESTART_AFTER", 6)
    monkeypatch.setattr(extract, "OVERLAP", 25)
    # The search restarts after 80, and Shopify lists 75 after it.
    shop = SortedById([10, 20, 30, 50, 60, 80, 75, 90, 100])

    assert read(shop) == [10, 20, 30, 50, 60, 80, 75, 90, 100]
    assert shop.searches == ["id:>0", "id:>55"]


def test_an_order_further_out_of_order_than_the_overlap_fails_the_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(extract, "OVERLAP", 25)
    shop = SortedById([10, 20, 60, 30])

    with pytest.raises(SourceError, match="more than 25 IDs out of order"):
        _ = read(shop)


def test_a_search_that_brings_no_new_order_fails_instead_of_reading_forever(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(extract, "RESTART_AFTER", 6)
    shop = SortedById([10, 20, 30], endless=True)

    with pytest.raises(SourceError, match="search of orders brought no new node"):
        _ = read(shop)
