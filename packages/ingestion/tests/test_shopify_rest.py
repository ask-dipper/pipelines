"""``graphql.rest`` reads the rest of a nested connection for every Shopify
source: the page that came with its owner, then each following page.
``extract.nodes`` pages a connection from its first page or a cursor."""

import pytest

from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import nodes
from analytics_ingestion.shopify.graphql import Nested, rest
from analytics_ingestion.shopify.jsonvalue import JsonObject, as_object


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


def _page(ids: list[str], after: str | None) -> JsonObject:
    return as_object(owner(ids, after)["lines"], "lines")


def test_nodes_follow_each_page_from_the_first() -> None:
    pages = {None: _page(["1"], "a"), "a": _page(["2"], None)}
    asked: list[str | None] = []

    def fetch(cursor: str | None) -> JsonObject:
        asked.append(cursor)
        return pages[cursor]

    assert list(nodes(fetch, "lines")) == [{"id": "1"}, {"id": "2"}]
    assert asked == [None, "a"]


def test_nodes_end_when_the_connections_owner_has_gone() -> None:
    def fetch(cursor: str | None) -> JsonObject | None:
        return _page(["1"], "a") if cursor is None else None

    assert list(nodes(fetch, "lines")) == [{"id": "1"}]


def test_nodes_from_a_cursor_fail_if_it_comes_back() -> None:
    with pytest.raises(SourceError, match="Nonadvancing lines cursor"):
        _ = list(nodes(lambda _: _page(["2"], "a"), "lines", "a"))


def test_a_connection_with_its_own_connections_names_its_kind() -> None:
    with pytest.raises(ValueError, match="names its kind"):
        _ = Nested("id", 10, 50, nested={"metafields": Nested("id", 5, 50)})
