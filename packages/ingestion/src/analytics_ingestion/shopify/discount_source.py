"""Shopify discounts, read by update window (ADR 0058).

``windowed()`` is the source: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator.

``discounts`` holds code and automatic discounts with their tags, classes,
buyers, item lists, countries and metafields. A load reads every discount
Shopify's ``updated_at`` search puts in its window and merges it on its key
as Shopify has it now. ``discount_codes`` is read through those discounts:
every redeem code of each code discount the load read, merged on the code's
key. Asked for alone, it still reads the window's discounts, without storing
them.

Each page of discounts, and of a discount's codes, is a new search after the
last ID read, so no read relies on a cursor past Shopify's 25,000-node limit.
A discount deleted during the read is left out. A node that breaks the field
contract fails the load, since it means the API changed.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping
from datetime import datetime

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.shopify.client import ExecutionLimits, ShopifyClient, Transport
from analytics_ingestion.shopify.discount_model import (
    CODE_COLUMNS,
    CODES_TABLE,
    DISCOUNT_COLUMNS,
    DISCOUNT_NESTED_TABLES,
    DISCOUNTS_TABLE,
    TABLE_DESCRIPTIONS,
)
from analytics_ingestion.shopify.discount_parse import parse_code, parse_discount
from analytics_ingestion.shopify.discount_queries import (
    CODES_AFTER,
    DISCOUNTS,
    ITEM_LISTS,
    ITEMS_FOLLOW,
    METAFIELDS_FOLLOW,
    SIDES,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import Shop, next_cursor
from analytics_ingestion.shopify.graphql import follow
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    required_str,
)
from analytics_ingestion.shopify.pipeline import (
    SCHEMA_CONTRACT,
    Row,
    column_hints,
    pipeline,
)
from analytics_ingestion.shopify.queries import search_window
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_discounts"
REQUIRED_SCOPES = frozenset({"read_discounts"})
# Runaway guards for one load; not a freshness target.
LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=2 * 1024**3, max_active_seconds=4 * 3600
)

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        DISCOUNTS_TABLE,
        ("shop_id", "discount_id"),
        "updated_at",
        TABLE_DESCRIPTIONS[DISCOUNTS_TABLE],
        nested={
            "__".join((DISCOUNTS_TABLE, *path)): [(c.name, c.data_type) for c in cols]
            for path, cols in DISCOUNT_NESTED_TABLES.items()
        },
    ),
    # Read through the discounts, so filtered on their update time.
    Table(
        CODES_TABLE,
        ("shop_id", "code_id"),
        "updated_at",
        TABLE_DESCRIPTIONS[CODES_TABLE],
        parent=DISCOUNTS_TABLE,
    ),
)


def windowed(
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> WindowedSource:
    """Discounts behind the ``kit.windowed`` interface; tests pass a fake
    ``transport``."""

    def opened(env: Mapping[str, str]) -> Pipeline:
        return pipeline(settings_from_env(env, SOURCE), "discounts")

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        settings = settings_from_env(env, SOURCE)
        shop = Shop(settings, REQUIRED_SCOPES, LIMITS, transport, sleeper)
        return discounts(shop, start, end)

    return WindowedSource(SOURCE, TABLES, opened, read)


@dlt.source(name=SOURCE)
def discounts(shop: Shop, start: datetime, end: datetime) -> list[DltResource]:
    found = dlt.resource(
        _discounts(shop, start, end),
        name=DISCOUNTS_TABLE,
        write_disposition="merge",
        primary_key=list(TABLES[0].primary_key),
        columns=column_hints(DISCOUNT_COLUMNS),
        nested_hints={
            path: {"columns": column_hints(declared)}
            for path, declared in DISCOUNT_NESTED_TABLES.items()
        },
        schema_contract=SCHEMA_CONTRACT,
    )

    def codes(discount: Row) -> Iterator[object]:
        # An empty window passes on its table marker, an empty list.
        if discount and discount.get("method") == "code":
            yield from _codes(shop, str(discount["discount_id"]))
        yield dlt.mark.materialize_table_schema()

    return [
        found,
        found
        | dlt.transformer(
            codes,
            name=CODES_TABLE,
            write_disposition="merge",
            primary_key=list(TABLES[1].primary_key),
            columns=column_hints(CODE_COLUMNS),
            schema_contract=SCHEMA_CONTRACT,
        ),
    ]


def _discounts(shop: Shop, start: datetime, end: datetime) -> Iterator[object]:
    """Every discount Shopify's search puts in ``[start, end)``, with all of
    its children, parsed. With none, the table is still created."""
    shop_id = shop.shop_id
    window = search_window("updated_at", start, end)
    last = 0
    found = 0
    while True:
        data = shop.client.query(
            DISCOUNTS, {"search": f"{window} id:>{last}"}, path="discountNodes_page"
        )
        page = as_object(data.get("discountNodes"), "discountNodes")
        nodes = objects(page.get("nodes"), "discountNodes")
        for node in nodes:
            last = _after(node, last, "discountNodes")
            whole = _complete(shop.client, node)
            if whole is not None:
                found += 1
                yield parse_discount(shop_id, whole)
        if next_cursor(page, set(), "discountNodes") is None:
            break
        if not nodes:
            raise SourceError("A page of discounts was empty but not the last")
    if not found:
        yield dlt.mark.materialize_table_schema()


def _complete(client: ShopifyClient, node: JsonObject) -> JsonObject | None:
    """``node`` with its metafields and item lists replaced by all of their
    nodes, or None if the discount was deleted during the read."""
    node_id = required_str(node, "id")
    metafields = follow(
        client, node_id, "metafields", node, METAFIELDS_FOLLOW, "discount:metafields"
    )
    if metafields is None:
        return None
    discount = dict(as_object(node.get("discount"), "discount"))
    for side in SIDES:
        if discount.get(side) is None:
            continue
        reduction = dict(as_object(discount[side], side))
        items = dict(as_object(reduction.get("items"), "items"))
        for name in ITEM_LISTS:
            if name not in items:
                continue
            found = follow(
                client,
                node_id,
                name,
                items,
                ITEMS_FOLLOW[(side, name)],
                f"discount:{side}:items:{name}",
                ("discount", side, "items"),
            )
            if found is None:
                return None
            items[name] = found
        reduction["items"] = items
        discount[side] = reduction
    return {**node, "metafields": metafields, "discount": discount}


def _codes(shop: Shop, discount_id: str) -> Iterator[Row]:
    """Every redeem code of ``discount_id``; none once it is deleted."""
    last = 0
    while True:
        data = shop.client.query(
            CODES_AFTER, {"id": discount_id, "search": f"id:>{last}"}, path="codes"
        )
        if data.get("node") is None:
            return
        node = as_object(data["node"], "node")
        discount = as_object(node.get("discount"), "discount")
        page = as_object(discount.get("codes"), "codes")
        codes = objects(page.get("nodes"), "codes")
        for code in codes:
            last = _after(code, last, "codes")
            yield parse_code(shop.shop_id, discount_id, code)
        if next_cursor(page, set(), "codes") is None:
            return
        if not codes:
            raise SourceError("A page of codes was empty but not the last")


def _after(node: JsonObject, last: int, label: str) -> int:
    """The ID number of ``node``, which must follow ``last``: each page reads
    after the last ID, so any other order could read forever."""
    number = required_str(node, "id").rsplit("/", 1)[-1]
    if not number.isdecimal() or int(number) <= last:
        raise SourceError(f"{label} did not come in ascending ID order")
    return int(number)
