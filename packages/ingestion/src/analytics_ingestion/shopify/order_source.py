"""Shopify orders, read by update window (ADR 0058).

``windowed()`` is the source: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator.

* ``orders`` holds each order with its lines, refunds, transactions,
  discounts, shipping, sales agreements, fulfillments and attribution. A load
  reads every order Shopify's ``updated_at`` search puts in its window,
  follows each eligible order's nested connections to their last pages, and
  merges the order on its key as Shopify has it now. Wide windows split into
  disjoint ``updated_at`` sub-windows listed side by side, and each page's
  follow-up reads run in a bounded worker pool so several pages complete at
  once while the next are listed.
* ``order_ids`` lists every eligible order Shopify has now. Replaced by each
  load, it prunes ``orders`` with their children (``kit.prune``).

When the caller supplies a retention floor, both reads omit orders processed
before that instant (by creation time if the processing time is unavailable).

Every listing is sorted by creation time, which order IDs do not follow. A
search follows its cursor, and well before Shopify's 25,000-node cursor limit
a new search starts at the last second read (``created_at:>=``), skipping the
orders of that second already read (``extract.listing``). An
order that changes while it is read is left out; its change moves it into a
later window. An order that breaks the field contract, or whose transactions
or refunds Shopify truncates, fails the load, since its rows would be wrong.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import datetime
from itertools import batched

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.shopify.client import ExecutionLimits, ShopifyClient, Transport
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import (
    REQUIRED_SCOPES,
    Shop,
    next_cursor,
)
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    objects,
    optional_instant,
    required_instant,
    required_str,
)
from analytics_ingestion.shopify.model import (
    ID_COLUMNS,
    IDS_TABLE,
    NESTED_TABLES,
    ORDER_COLUMNS,
    ROOT_TABLE,
    TABLE_DESCRIPTIONS,
    ParsedOrder,
    RefundChildren,
    parse_order,
)
from analytics_ingestion.shopify.order_extras import Followed, unique, with_extras
from analytics_ingestion.shopify.order_streams import slices, stream_ids, stream_orders
from analytics_ingestion.shopify.pipeline import (
    Row,
    nested_tables,
    pipeline,
    table_resource,
)
from analytics_ingestion.shopify.queries import (
    ORDER_CHILD_FIELDS,
    REFUND_CHILD_FIELDS,
    REFUNDS_PER_HYDRATION_REQUEST,
    agreement_sales_query,
    format_instant,
    order_child_page_query,
    order_lines_page_query,
    refund_child_page_query,
    refund_children_query,
    search_window,
)
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_orders"
# Runaway guards for one load; not a freshness target. A sale day of about
# 105,000 orders reads in some 20,000 requests.
LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=8 * 1024**3, max_active_seconds=6 * 3600
)
KEY = ("shop_id", "order_id")

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        ROOT_TABLE,
        KEY,
        "updated_at",
        TABLE_DESCRIPTIONS[ROOT_TABLE],
        nested=nested_tables(ROOT_TABLE, NESTED_TABLES),
    ),
    Table(IDS_TABLE, KEY, None, TABLE_DESCRIPTIONS[IDS_TABLE], prunes=ROOT_TABLE),
)


def windowed(
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    *,
    retain_from: datetime | None = None,
) -> WindowedSource:
    """Orders behind the ``kit.windowed`` interface, with an optional floor
    on order date independent of each update window."""

    def opened(env: Mapping[str, str]) -> Pipeline:
        return pipeline(settings_from_env(env, SOURCE), "orders")

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        settings = settings_from_env(env, SOURCE)
        shop = Shop(settings, REQUIRED_SCOPES, LIMITS, transport, sleeper)
        return orders(Reader(shop, retain_from), start, end)

    return WindowedSource(SOURCE, TABLES, opened, read)


@dlt.source(name=SOURCE)
def orders(reader: Reader, start: datetime, end: datetime) -> list[DltResource]:
    return [
        table_resource(
            TABLES[0], ORDER_COLUMNS, reader.orders(start, end), NESTED_TABLES
        ),
        table_resource(TABLES[1], ID_COLUMNS, reader.ids()),
    ]


class Reader:
    """Reads one shop's orders across parallel sub-windows and completion workers."""

    def __init__(self, shop: Shop, retain_from: datetime | None = None) -> None:
        self.shop = shop
        self.retain_from = retain_from

    @property
    def client(self) -> ShopifyClient:
        return self.shop.client

    def orders(self, start: datetime, end: datetime) -> Iterator[list[Row]]:
        """Every order the search puts in ``[start, end)``, with every child.

        Wide windows split into disjoint ``updated_at`` sub-windows listed side
        by side; each listed page completes its follow-up reads in a bounded
        worker pool and yields as soon as it is ready.
        """
        windows = [search_window("updated_at", s, e) for s, e in slices(start, end)]
        _ = self.shop.shop_id  # Resolved here, before any worker thread starts.
        yield from stream_orders(
            self.client, windows, self.retained, self.complete_page
        )

    def _since(self) -> str:
        if self.retain_from is None:
            return ""
        floor = format_instant(self.retain_from)
        return f'(processed_at:>="{floor}" OR created_at:>="{floor}")'

    def retained(self, node: JsonObject) -> bool:
        if self.retain_from is None:
            return True
        placed = optional_instant(node, "processedAt") or required_instant(
            node, "createdAt"
        )
        return placed >= self.retain_from

    def keys(self) -> Iterator[tuple[str, str]]:
        """Every retained key, parallelized across ``created_at`` sub-windows.

        The search asks Shopify only for orders processed or created on or
        after the cutoff, a superset of the retained ones, so a load reads the
        retained orders' IDs rather than every order the shop ever had.
        """
        yield from stream_ids(
            self.client, self.shop.shop_id, self._since(), self.retained
        )

    def ids(self) -> Iterator[Row]:
        for shop_id, order_id in self.keys():
            yield {"shop_id": shop_id, "order_id": order_id}

    def complete_page(self, roots: Sequence[JsonObject]) -> Iterator[Row]:
        """The page's orders parsed with all of their children, leaving out
        each order that changed or vanished while it was read."""
        followed: Followed = []
        for root in roots:
            order_id = gid(root.get("id"), "Order", "order.id")
            lines = self._follow(order_id, "lineItems", root, order_lines_page_query())
            children: JsonObject = {}
            for name in ORDER_CHILD_FIELDS:
                nodes = self._follow(order_id, name, root, order_child_page_query(name))
                if nodes is not None and name == "agreements":
                    nodes = self._agreements(order_id, nodes)
                if nodes is None:
                    break
                children[name] = nodes
            if lines is not None and len(children) == len(ORDER_CHILD_FIELDS):
                followed.append(({**root, **children}, lines))
        followed, _ = with_extras(self.client, followed)
        refunds = self._refunds(
            [
                gid(item.get("id"), "Refund", "refund.id")
                for data, _ in followed
                for item in objects(data.get("refunds"), "refunds")
            ]
        )
        for data, lines in followed:
            parsed = parse_order(self.shop.shop_id, data, lines, refunds)
            if isinstance(parsed, ParsedOrder):
                yield parsed.content
            elif parsed.reason != "refund_children_missing":
                raise SourceError(f"Order {parsed.order_id}: {parsed.reason}")

    def _follow(
        self, order_id: str, name: str, root: JsonObject, document: str
    ) -> list[JsonObject] | None:
        """Every node of one order connection, or None if the order vanished."""
        page = as_object(root.get(name), name)
        nodes = objects(page.get("nodes"), name)
        cursors: set[str] = set()
        while (cursor := next_cursor(page, cursors, name)) is not None:
            data = self.client.query(
                document, {"id": order_id, "after": cursor}, path=f"order_page:{name}"
            )
            if data.get("order") is None:
                return None
            parent = as_object(data.get("order"), "order page")
            if parent.get("id") != order_id:
                raise SourceError("Order page returned another identity")
            page = as_object(parent.get(name), name)
            nodes.extend(objects(page.get("nodes"), name))
        unique(nodes, "index" if name == "discountApplications" else "id", name)
        return nodes

    def _agreements(
        self, order_id: str, agreements: Sequence[JsonObject]
    ) -> list[JsonObject] | None:
        result: list[JsonObject] = []
        for agreement in agreements:
            sales = self._sales(order_id, agreement)
            if sales is None:
                return None
            result.append({**agreement, "sales": sales})
        return result

    def _sales(self, order_id: str, agreement: JsonObject) -> list[JsonObject] | None:
        """Every sale of one agreement. A sales agreement is not a node, so
        its pages are read through the order and its identity checked."""
        identity = required_str(agreement, "id")
        suffix = identity.rsplit("/", 1)[-1]
        if not suffix.isdigit():
            raise SourceError("Invalid sales agreement identity")
        page = as_object(agreement.get("sales"), "sales")
        sales = objects(page.get("nodes"), "sales")
        cursors: set[str] = set()
        while (cursor := next_cursor(page, cursors, "sales")) is not None:
            data = self.client.query(
                agreement_sales_query(),
                {"id": order_id, "search": f"id:{suffix}", "after": cursor},
                path="sales_page",
            )
            if data.get("order") is None:
                return None
            parent = as_object(data.get("order"), "sales order")
            if parent.get("id") != order_id:
                raise SourceError("Sales page returned another order")
            matches = objects(
                as_object(parent.get("agreements"), "agreements").get("nodes"),
                "agreements",
            )
            if not matches:
                return None
            if len(matches) != 1 or matches[0].get("id") != identity:
                raise SourceError("Sales page did not resolve its agreement")
            page = as_object(matches[0].get("sales"), "sales")
            sales.extend(objects(page.get("nodes"), "sales"))
        unique(sales, "id", "sales")
        return sales

    def _refunds(self, refund_ids: Sequence[str]) -> dict[str, RefundChildren]:
        """Complete child connections; a refund that vanished is left out."""
        result: dict[str, RefundChildren] = {}
        for batch in batched(refund_ids, REFUNDS_PER_HYDRATION_REQUEST):
            nodes = self.client.nodes(
                refund_children_query(), batch, path="refund_children"
            )
            for refund_id, refund in zip(batch, nodes, strict=True):
                if refund is None:
                    continue
                lines, adjustments, shipping, transactions = (
                    self._refund_pages(refund_id, name, refund)
                    for name in REFUND_CHILD_FIELDS
                )
                result[refund_id] = RefundChildren(
                    lines, adjustments, shipping, transactions
                )
        return result

    def _refund_pages(
        self, refund_id: str, name: str, refund: JsonObject
    ) -> list[JsonObject]:
        page = as_object(refund.get(name), name)
        nodes = objects(page.get("nodes"), name)
        cursors: set[str] = set()
        while (cursor := next_cursor(page, cursors, "refund child")) is not None:
            data = self.client.query(
                refund_child_page_query(name),
                {"id": refund_id, "after": cursor},
                path=f"refund_page:{name}",
            )
            page = as_object(as_object(data.get("node"), "refund").get(name), name)
            nodes.extend(objects(page.get("nodes"), name))
        identities = [str(node["id"]) for node in nodes if node.get("id") is not None]
        if len(set(identities)) != len(identities):
            raise SourceError("Duplicate refund child identity")
        return nodes
