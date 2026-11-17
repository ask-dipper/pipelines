"""What a comparing lookback reads: the orders raw lacks or holds older.

A lookback rereads a window of change times for orders Shopify showed after
the refresh had read past them. Reading every order of the window in full
costs about a hundred times what listing their IDs and change times does, and
most of them are already in raw at the version listed.

So this lists each order's ID and ``updatedAt`` in the window, reads from raw
the change time of every order changed since the window's start, and selects
the orders raw lacks or holds at an older change time. The caller reads only
those in full.

It trusts what every refresh already trusts: Shopify moves ``updatedAt`` when
an order changes. It does not find an order whose content changed at an
unchanged ``updatedAt``, and it does nothing about an order raw holds that
Shopify no longer lists; count reconciliation finds those.
"""

from collections.abc import Mapping
from datetime import UTC, datetime

from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.jsonvalue import gid
from analytics_ingestion.shopify.load_cycle import Window
from analytics_ingestion.shopify.pipeline import select_rows
from analytics_ingestion.shopify.queries import orders_versions_query
from analytics_ingestion.shopify.windows import WindowRoots, updated_at

_ORDERS = {"orders": "orders"}


def listed_versions(client: ShopifyClient, window: Window) -> dict[str, datetime]:
    """Each order Shopify lists with a change time in ``window``, with that
    time. An order listed twice keeps its newer time."""
    listed: dict[str, datetime] = {}
    roots = WindowRoots(client, "orders", orders_versions_query())
    for nodes in roots.read(window):
        for node in nodes:
            order_id = gid(node.get("id"), "Order", "order.id")
            version = updated_at(node)
            if order_id not in listed or listed[order_id] < version:
                listed[order_id] = version
    return listed


def loaded_versions(
    pipeline: Pipeline, shop_id: str, start: datetime
) -> dict[str, datetime]:
    """The change time raw holds for each order changed at or after ``start``.
    An order raw holds at an earlier time is older than anything a listing
    from ``start`` finds, so it need not be read. Empty before the first load."""
    rows = select_rows(
        pipeline,
        _ORDERS,
        "select order_id, updated_at from {orders} "
        "where shop_id = %s and updated_at >= %s",
        shop_id,
        start,
    )
    loaded: dict[str, datetime] = {}
    for order_id, version in rows:
        if not isinstance(version, datetime):
            raise SourceError("Raw orders returned a non-timestamp updated_at")
        loaded[str(order_id)] = version.replace(tzinfo=version.tzinfo or UTC)
    return loaded


def stale(listed: Mapping[str, datetime], loaded: Mapping[str, datetime]) -> list[str]:
    """The listed orders raw lacks or holds at an older change time, by ID."""
    return sorted(
        order_id
        for order_id, version in listed.items()
        if order_id not in loaded or loaded[order_id] < version
    )
