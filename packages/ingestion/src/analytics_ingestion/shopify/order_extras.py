"""Fulfillment and attribution data of a page's orders.

The order page cannot hold this data within the query cost limit, so it is
read for the page's orders in batched ``nodes`` reads, and every list is
followed to its last page. Each read also returns the order's ``updatedAt``:
an order that changed or vanished after its page was read is left for a later
read, like an order that moves between pages, so one observation never mixes
two versions of an order.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from itertools import batched

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    objects,
    required_int,
    required_str,
)
from analytics_ingestion.shopify.queries import (
    EXTRA_FULFILLMENT_PAGE,
    EXTRA_LINES,
    EXTRAS_PER_REQUEST,
    FULFILLMENT_LIMIT,
    extra_lines_query,
    fulfillment_order_fulfillments_query,
    order_extra_page_query,
    order_extras_query,
    order_fulfillments_query,
)

# An order page's orders, each with its complete line items.
Followed = list[tuple[JsonObject, list[JsonObject]]]


class _Moved(Exception):
    """The order changed or vanished while its lists were read."""


def with_extras(client: ShopifyClient, followed: Followed) -> tuple[Followed, int]:
    """The orders with their extra data merged in, and how many moved."""
    ids = [gid(data.get("id"), "Order", "order.id") for data, _ in followed]
    nodes: list[JsonObject | None] = []
    for batch in batched(ids, EXTRAS_PER_REQUEST):
        nodes.extend(client.nodes(order_extras_query(), batch, path="order_extras"))
    kept: Followed = []
    for (data, lines), node in zip(followed, nodes, strict=True):
        try:
            if node is None:
                raise _Moved
            extras = _Extras(client, node, required_str(data, "updatedAt")).read()
        except _Moved:
            continue
        kept.append(({**data, **extras}, lines))
    return kept, len(followed) - len(kept)


class _Extras:
    """Reads one order's lists to their end, checking its version each time."""

    def __init__(self, client: ShopifyClient, node: JsonObject, version: str) -> None:
        self.client = client
        self.node = node
        self.order_id = required_str(node, "id")
        self.version = version
        self._check(node)

    def read(self) -> JsonObject:
        node = self.node
        orders = [
            {**item, "lineItems": self._lines("FulfillmentOrder", item)}
            for item in self._connection("fulfillmentOrders")
        ]
        fulfillments = [
            {**item, "fulfillmentLineItems": self._lines("Fulfillment", item)}
            for item in self._fulfillments(orders)
        ]
        return {
            **{key: value for key, value in node.items() if key != "id"},
            "fulfillmentOrders": orders,
            "fulfillments": fulfillments,
            "metafields": self._connection("metafields"),
        }

    def _check(self, order: object) -> JsonObject:
        if order is None:
            raise _Moved
        data = as_object(order, "order")
        if data.get("id") != self.order_id:
            raise SourceError("Order read returned another identity")
        if required_str(data, "updatedAt") != self.version:
            raise _Moved
        return data

    def _fulfillments(
        self, fulfillment_orders: Sequence[JsonObject]
    ) -> list[JsonObject]:
        items = objects(self.node.get("fulfillments"), "fulfillments")
        expected, precision = _fulfillments_count(self.node)
        if precision == "EXACT" and len(items) == expected:
            unique(items, "id", "fulfillments")
            return items
        if len(items) < EXTRA_FULFILLMENT_PAGE:
            raise SourceError(
                f"Order {self.order_id} fulfillments could not be verified: "
                f"read {len(items)}, expected {expected} ({precision})"
            )
        data = self.client.query(
            order_fulfillments_query(),
            {"id": self.order_id},
            path="order_fulfillments",
        )
        order = self._check(data.get("order"))
        items = objects(order.get("fulfillments"), "fulfillments")
        expected, precision = _fulfillments_count(order)
        if precision == "EXACT" and len(items) == expected:
            unique(items, "id", "fulfillments")
            return items
        if len(items) >= FULFILLMENT_LIMIT:
            items = self._fulfillments_from_orders(fulfillment_orders)
        if precision != "EXACT" or len(items) != expected:
            raise SourceError(
                f"Order {self.order_id} fulfillments could not be verified: "
                f"read {len(items)}, expected {expected} ({precision})"
            )
        unique(items, "id", "fulfillments")
        return items

    def _fulfillments_from_orders(
        self, fulfillment_orders: Sequence[JsonObject]
    ) -> list[JsonObject]:
        seen: dict[str, JsonObject] = {}
        for fo in fulfillment_orders:
            fo_id = required_str(fo, "id")
            cursor: str | None = None
            cursors: set[str] = set()
            while True:
                data = self.client.query(
                    fulfillment_order_fulfillments_query(),
                    {"id": fo_id, "after": cursor},
                    path="order_fulfillments:fulfillment_order",
                )
                node = data.get("node")
                if node is None:
                    raise _Moved
                fo_node = as_object(node, "FulfillmentOrder")
                self._check(fo_node.get("order"))
                page = as_object(fo_node.get("fulfillments"), "fulfillments")
                for item in objects(page.get("nodes"), "fulfillments"):
                    seen.setdefault(required_str(item, "id"), item)
                cursor = next_cursor(page, cursors, "fulfillments")
                if cursor is None:
                    break
        return list(seen.values())

    def _connection(self, name: str) -> list[JsonObject]:
        def fetch(cursor: str) -> JsonObject:
            data = self.client.query(
                order_extra_page_query(name),
                {"id": self.order_id, "after": cursor},
                path=f"order_extras:{name}",
            )
            return self._check(data.get("order"))

        return _pages(self.node, name, fetch)

    def _lines(self, kind: str, owner: JsonObject) -> list[JsonObject]:
        name = EXTRA_LINES[kind][0]
        identity = required_str(owner, "id")

        def fetch(cursor: str) -> JsonObject:
            data = self.client.query(
                extra_lines_query(kind),
                {"id": identity, "after": cursor},
                path=f"order_extras:{name}",
            )
            if data.get("node") is None:
                raise _Moved
            return as_object(data.get("node"), kind)

        return _pages(owner, name, fetch)


def _pages(
    owner: JsonObject, name: str, fetch: Callable[[str], JsonObject]
) -> list[JsonObject]:
    """Every node of the connection ``name`` of ``owner``; ``fetch`` returns
    the owner of the page after a cursor."""
    page = as_object(owner.get(name), name)
    nodes = objects(page.get("nodes"), name)
    cursors: set[str] = set()
    while (cursor := next_cursor(page, cursors, name)) is not None:
        page = as_object(fetch(cursor).get(name), name)
        nodes.extend(objects(page.get("nodes"), name))
    unique(nodes, "id", name)
    return nodes


def _fulfillments_count(order: JsonObject) -> tuple[int, str]:
    raw = order.get("fulfillmentsCount")
    if raw is None:
        raise SourceError("Order read missing fulfillmentsCount")
    count_data = as_object(raw, "fulfillmentsCount")
    return required_int(count_data, "count"), required_str(count_data, "precision")


def unique(nodes: Sequence[JsonObject], key: str, label: str) -> None:
    """Fail when a node lacks its identity ``key`` or shares it."""
    identities = [node.get(key) for node in nodes]
    if None in identities or len(set(map(str, identities))) != len(identities):
        raise SourceError(f"Missing or duplicate {label} identity")
