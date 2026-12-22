"""Shopify must not merge or delete from incomplete searches."""

from pathlib import Path

import pytest

from analytics_ingestion.shopify.errors import SourceError
from tests.shopify_fakes import FakeShop, order
from tests.test_order_source import minute, rows, run
from tests.test_shopify_client import Replies, client, ok


def test_unrelated_ids_cannot_erase_all_orders(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(1)))
    _ = run(tmp_path, shop)
    shop.orders.clear()
    shop.add(order(2, updated=minute(1)))
    with pytest.raises(ValueError, match="could remove all"):
        _ = run(tmp_path, shop, ["order_ids"])
    assert rows(tmp_path, "select count(*) from {s}.orders__lines") == [(1,)]


def test_reject_ignored_search_even_with_complete_data() -> None:
    warning = {"field": "id", "message": "private query"}
    reply = ok({"data": {}, "extensions": {"search": [{"warnings": [warning]}]}})
    with pytest.raises(SourceError, match="search warning for id") as failure:
        client(Replies([reply])).query("query")
    assert "private" not in str(failure.value)


def test_internal_error_discards_partial_data_and_retries() -> None:
    partial = ok(
        {
            "data": {"partial": True},
            "errors": [{"extensions": {"code": "INTERNAL_SERVER_ERROR"}}],
        }
    )
    transport = Replies([partial, ok({"data": {"complete": True}})])
    assert client(transport).query("query") == {"complete": True}
    assert transport.posts == 2
