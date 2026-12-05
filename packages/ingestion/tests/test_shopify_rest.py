"""``graphql.rest`` reads the rest of a nested connection for every Shopify
source: the page that came with its owner, then each following page."""

import pytest

from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.graphql import rest
from analytics_ingestion.shopify.jsonvalue import JsonObject


def owner(ids: list[str], after: str | None) -> JsonObject:
    """An owner whose ``lines`` page holds ``ids`` and continues at ``after``."""
    return {
        "lines": {
            "nodes": [{"id": each} for each in ids],
            "pageInfo": {"hasNextPage": after is not None, "endCursor": after},
        }
    }


def test_every_page_is_read_in_order() -> None:
    pages = {"a": owner(["2"], "b"), "b": owner(["3"], None)}
    asked: list[str] = []

    def fetch(cursor: str) -> JsonObject:
        asked.append(cursor)
        return pages[cursor]

    assert rest(owner(["1"], "a"), "lines", fetch) == [
        {"id": "1"},
        {"id": "2"},
        {"id": "3"},
    ]
    assert asked == ["a", "b"]


def test_a_single_page_asks_for_no_other() -> None:
    def fetch(cursor: str) -> JsonObject:
        raise AssertionError(cursor)

    assert rest(owner(["1"], None), "lines", fetch) == [{"id": "1"}]


def test_an_owner_that_vanished_has_no_nodes() -> None:
    assert rest(owner(["1"], "a"), "lines", lambda _: None) is None


def test_a_cursor_that_does_not_advance_fails() -> None:
    with pytest.raises(SourceError, match="Nonadvancing lines cursor"):
        _ = rest(owner(["1"], "a"), "lines", lambda _: owner(["2"], "a"))


def test_a_page_without_an_explicit_end_fails() -> None:
    truncated: JsonObject = {"lines": {"nodes": [], "pageInfo": {}}}
    with pytest.raises(SourceError, match="Invalid lines pageInfo"):
        _ = rest(owner(["1"], "a"), "lines", lambda _: truncated)
