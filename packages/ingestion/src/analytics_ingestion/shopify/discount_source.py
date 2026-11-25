"""Shopify discounts, read by update window (ADR 0058).

``windowed()`` is the source: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator.

* ``discounts`` holds code and automatic discounts with their tags, classes,
  buyers, item lists, countries and metafields. A load reads every discount
  Shopify's ``updated_at`` search puts in its window and merges it on its key
  as Shopify has it now.
* ``discount_codes`` holds every redeem code of the code discounts updated in
  the window, and the codes created in the window of every active or
  scheduled code discount: an app can add codes without changing the
  discount's ``updated_at``. Merged on the code's key.
* ``discount_ids`` is a snapshot of every discount's ID, replaced by each
  load, so staging can leave out the discounts Shopify no longer has.

Every listing is sorted by ID and each page is a new search after the last
ID read, as are the rest of a discount's codes, so no read relies on a cursor
past Shopify's 25,000-node limit. A discount deleted during the read is left
out. A node that breaks the field contract fails the load, since it means the
API changed.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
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
    ID_COLUMNS,
    IDS_TABLE,
    TABLE_DESCRIPTIONS,
)
from analytics_ingestion.shopify.discount_parse import parse_code, parse_discount
from analytics_ingestion.shopify.discount_queries import (
    CODE_DISCOUNTS,
    CODES_AFTER,
    CODES_BEFORE,
    DISCOUNT_IDS,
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
    optional_instant,
    required_str,
)
from analytics_ingestion.shopify.pipeline import (
    SCHEMA_CONTRACT,
    Column,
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
# Code discounts that can still be used, so can still gain codes.
USABLE = "(status:active OR status:scheduled)"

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
    # The discount's updated_at, or the code's created_at for usable ones.
    Table(
        CODES_TABLE,
        ("shop_id", "code_id"),
        "updated_at",
        TABLE_DESCRIPTIONS[CODES_TABLE],
    ),
    Table(IDS_TABLE, ("shop_id", "discount_id"), None, TABLE_DESCRIPTIONS[IDS_TABLE]),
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
    window = search_window("updated_at", start, end)
    return [
        _resource(
            TABLES[0],
            DISCOUNT_COLUMNS,
            _discounts(shop, window),
            DISCOUNT_NESTED_TABLES,
        ),
        _resource(TABLES[1], CODE_COLUMNS, _codes(shop, window, start)),
        _resource(TABLES[2], ID_COLUMNS, _ids(shop)),
    ]


def _resource(
    table: Table,
    columns: Sequence[Column],
    rows: Iterator[object],
    nested: Mapping[tuple[str, ...], Sequence[Column]] | None = None,
) -> DltResource:
    """``rows`` as ``table``, merged on its key if windowed, else replaced;
    with none, the table is still created."""

    def created() -> Iterator[object]:
        yield from rows
        yield dlt.mark.materialize_table_schema()

    return dlt.resource(
        created(),
        name=table.name,
        write_disposition="merge" if table.windowed else "replace",
        primary_key=list(table.primary_key),
        columns=column_hints(columns),
        nested_hints={
            path: {"columns": column_hints(declared)}
            for path, declared in (nested or {}).items()
        },
        schema_contract=SCHEMA_CONTRACT,
    )


def _listing(
    client: ShopifyClient, document: str, label: str, search: str
) -> Iterator[JsonObject]:
    """Every node of the ``label`` connection matching ``search``, in ID order;
    each page is a new search after the last ID read."""
    last = 0
    while True:
        data = client.query(
            document, {"search": f"{search} id:>{last}".strip()}, path=f"{label}_page"
        )
        page = as_object(data.get(label), label)
        nodes = objects(page.get("nodes"), label)
        for node in nodes:
            last = _after(node, last, label)
            yield node
        if next_cursor(page, set(), label) is None:
            return
        if not nodes:
            raise SourceError(f"A page of {label} was empty but not the last")


def _discounts(shop: Shop, window: str) -> Iterator[Row]:
    """Every discount Shopify's search puts in the window, with all of its
    children, parsed."""
    shop_id = shop.shop_id
    for node in _listing(shop.client, DISCOUNTS, "discountNodes", window):
        whole = _complete(shop.client, node)
        if whole is not None:
            yield parse_discount(shop_id, whole)


def _ids(shop: Shop) -> Iterator[Row]:
    """The ID of every discount Shopify has now."""
    shop_id = shop.shop_id
    for node in _listing(shop.client, DISCOUNT_IDS, "discountNodes", ""):
        yield {"shop_id": shop_id, "discount_id": required_str(node, "id")}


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


def _codes(shop: Shop, window: str, start: datetime) -> Iterator[Row]:
    """Every code of the code discounts updated in the window, then the codes
    created since ``start`` of every usable code discount. Each listing
    carries a discount's newest codes, so a discount whose codes all fit, or
    whose newest code is older than ``start``, costs no more requests."""
    shop_id = shop.shop_id
    read: set[str] = set()
    for node in _listing(shop.client, CODE_DISCOUNTS, "codeDiscountNodes", window):
        discount_id = required_str(node, "id")
        read.add(discount_id)
        listed = _listed(node)
        if next_cursor(listed, set(), "codes") is None:
            codes = objects(listed.get("nodes"), "codes")
        else:
            codes = list(_pages(shop.client, discount_id, ascending=True))
        yield from (parse_code(shop_id, discount_id, code) for code in codes)
    for node in _listing(shop.client, CODE_DISCOUNTS, "codeDiscountNodes", USABLE):
        discount_id = required_str(node, "id")
        if discount_id in read:
            continue
        for code in _newest(shop.client, discount_id, _listed(node)):
            created = optional_instant(code, "createdAt")
            if created is not None and created < start:
                break
            yield parse_code(shop_id, discount_id, code)


def _listed(node: JsonObject) -> JsonObject:
    """The page of newest codes a listing carries with a code discount."""
    return as_object(as_object(node.get("discount"), "discount").get("codes"), "codes")


def _newest(
    client: ShopifyClient, discount_id: str, listed: JsonObject
) -> Iterator[JsonObject]:
    """A code discount's codes, newest first, from the ``listed`` page on."""
    codes = objects(listed.get("nodes"), "codes")
    yield from codes
    if codes and next_cursor(listed, set(), "codes") is not None:
        last = int(required_str(codes[-1], "id").rsplit("/", 1)[-1])
        yield from _pages(client, discount_id, ascending=False, at=last)


def _pages(
    client: ShopifyClient, discount_id: str, *, ascending: bool, at: int = 0
) -> Iterator[JsonObject]:
    """A code discount's codes past ID ``at``, in ID order or its reverse;
    none once it is deleted."""
    document = CODES_AFTER if ascending else CODES_BEFORE
    while True:
        search = f"id:>{at}" if ascending else f"id:<{at}"
        data = client.query(
            document, {"id": discount_id, "search": search}, path="codes"
        )
        if data.get("node") is None:
            return
        node = as_object(data["node"], "node")
        page = _listed(node)
        codes = objects(page.get("nodes"), "codes")
        for code in codes:
            number = int(required_str(code, "id").rsplit("/", 1)[-1])
            if (number <= at) if ascending else (number >= at):
                raise SourceError("codes did not come in ID order")
            at = number
            yield code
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
