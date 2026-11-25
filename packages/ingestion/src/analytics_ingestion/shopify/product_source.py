"""Shopify's product catalog, read whole by every load (ADR 0058).

``windowed()`` is the source: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator.

Every table is a snapshot: products with their variants, media, metafields
and publications; collections with their rules, metafields, products and
publications; and the shop's publications with their sales channels. A load
pages each root connection sorted by ID, so a record changed during the read
keeps its place, reads every nested connection to its last page, and
replaces the table. The raw tables hold the catalog as Shopify has it now:
a deleted product or collection is gone, and Shopify keeps no past versions
to read. A load ignores its window.

A record deleted while its children are read is left out. A node that breaks
the field contract fails the load, since it means the API changed.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import datetime
from functools import cached_property

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.shopify.client import (
    Budget,
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import next_cursor, shop_identity
from analytics_ingestion.shopify.graphql import Nested, follow, follow_query
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    required_str,
)
from analytics_ingestion.shopify.pipeline import (
    SCHEMA_CONTRACT,
    Column,
    Row,
    column_hints,
    pipeline,
)
from analytics_ingestion.shopify.product_model import (
    COLLECTION_COLUMNS,
    COLLECTION_NESTED_TABLES,
    COLLECTIONS_TABLE,
    PRODUCT_COLUMNS,
    PRODUCT_NESTED_TABLES,
    PRODUCTS_TABLE,
    PUBLICATION_COLUMNS,
    PUBLICATION_NESTED_TABLES,
    PUBLICATIONS_TABLE,
    TABLE_DESCRIPTIONS,
)
from analytics_ingestion.shopify.product_parse import (
    parse_collection,
    parse_product,
    parse_publication,
)
from analytics_ingestion.shopify.product_queries import (
    COLLECTIONS,
    NESTED_KINDS,
    PRODUCTS,
    PUBLICATIONS,
    Entity,
)
from analytics_ingestion.shopify.settings import Settings, settings_from_env

SOURCE = "shopify_products"
REQUIRED_SCOPES = frozenset({"read_products", "read_publications"})
# Runaway guards for one load; not a freshness target.
LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=2 * 1024**3, max_active_seconds=4 * 3600
)
Children = Mapping[tuple[str, ...], Sequence[Column]]
Parse = Callable[[str, JsonObject], Row]


def _table(name: str, key: str, children: Children) -> Table:
    """A snapshot table keyed on the shop and ``key``, with its children."""
    return Table(
        name,
        ("shop_id", key),
        window_field=None,
        description=TABLE_DESCRIPTIONS[name],
        nested={
            "__".join((name, *path)): [(c.name, c.data_type) for c in columns]
            for path, columns in children.items()
        },
    )


# The manifest: what this source can load, for any orchestrator.
TABLES = (
    _table(PRODUCTS_TABLE, "product_id", PRODUCT_NESTED_TABLES),
    _table(COLLECTIONS_TABLE, "collection_id", COLLECTION_NESTED_TABLES),
    _table(PUBLICATIONS_TABLE, "publication_id", PUBLICATION_NESTED_TABLES),
)


class Shop:
    """The configured shop: one client, and the shop's ID once the credential
    is checked to reach it with the catalog scopes."""

    def __init__(
        self,
        settings: Settings,
        transport: Transport | None,
        sleeper: Callable[[float], None],
    ) -> None:
        self.settings = settings
        self._transport = transport
        self._sleeper = sleeper

    @cached_property
    def client(self) -> ShopifyClient:
        credentials = self.settings.credentials
        return ShopifyClient(
            credentials.shop_domain,
            credentials.access_token,
            Budget(LIMITS, sleeper=self._sleeper),
            self._transport,
        )

    @cached_property
    def shop_id(self) -> str:
        return shop_identity(self.client, REQUIRED_SCOPES)


def windowed(
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> WindowedSource:
    """The product catalog behind the ``kit.windowed`` interface; tests pass
    a fake ``transport``."""

    def opened(env: Mapping[str, str]) -> Pipeline:
        return pipeline(settings_from_env(env, SOURCE), "products")

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        del start, end  # Every table is a snapshot.
        return catalog(Shop(settings_from_env(env, SOURCE), transport, sleeper))

    return WindowedSource(SOURCE, TABLES, opened, read)


@dlt.source(name=SOURCE)
def catalog(shop: Shop) -> list[DltResource]:
    return [
        _replaced(
            TABLES[0],
            PRODUCT_COLUMNS,
            PRODUCT_NESTED_TABLES,
            _records(shop, PRODUCTS, parse_product),
        ),
        _replaced(
            TABLES[1],
            COLLECTION_COLUMNS,
            COLLECTION_NESTED_TABLES,
            _records(shop, COLLECTIONS, parse_collection),
        ),
        _replaced(
            TABLES[2],
            PUBLICATION_COLUMNS,
            PUBLICATION_NESTED_TABLES,
            _publications(shop),
        ),
    ]


def _replaced(
    table: Table,
    columns: Sequence[Column],
    children: Children,
    rows: Iterator[object],
) -> DltResource:
    """``table`` and its children, replaced in full by each load."""
    return dlt.resource(
        rows,
        name=table.name,
        write_disposition="replace",
        primary_key=list(table.primary_key),
        columns=column_hints(columns),
        nested_hints={
            path: {"columns": column_hints(declared)}
            for path, declared in children.items()
        },
        schema_contract=SCHEMA_CONTRACT,
    )


def _records(shop: Shop, entity: Entity, parse: Parse) -> Iterator[object]:
    """Every record of ``entity`` with all of its children, parsed. With none,
    the table is still replaced, by an empty one."""
    shop_id = shop.shop_id
    found = 0
    for node in _roots(shop.client, entity):
        whole = _complete(shop.client, node, entity.kind, entity.nested)
        if whole is None:
            continue
        found += 1
        yield parse(shop_id, whole)
    if not found:
        yield dlt.mark.materialize_table_schema()


def _roots(client: ShopifyClient, entity: Entity) -> Iterator[JsonObject]:
    """Every root node of ``entity``'s connection, page by page."""
    label = entity.connection
    cursors: set[str] = set()
    cursor: str | None = None
    while True:
        data = client.query(entity.page_query, {"after": cursor}, path=f"{label}_page")
        page = as_object(data.get(label), label)
        yield from objects(page.get("nodes"), label)
        cursor = next_cursor(page, cursors, label)
        if cursor is None:
            return


def _complete(
    client: ShopifyClient, node: JsonObject, kind: str, nested: Mapping[str, Nested]
) -> JsonObject | None:
    """``node`` with each nested connection replaced by all of its nodes, or
    None if it was deleted during the read."""
    node_id = required_str(node, "id")
    whole = dict(node)
    for name, connection in nested.items():
        document = follow_query(kind, name, connection)
        found = follow(client, node_id, name, node, document, f"{kind}:{name}")
        if found is None:
            return None
        if connection.nested:
            children: list[JsonObject] = []
            for child in found:
                full = _complete(client, child, NESTED_KINDS[name], connection.nested)
                if full is None:
                    return None
                children.append(full)
            found = children
        whole[name] = found
    return whole


def _publications(shop: Shop) -> Iterator[object]:
    """Every publication of the shop with its sales channels."""
    shop_id = shop.shop_id
    cursors: set[str] = set()
    cursor: str | None = None
    found = 0
    while True:
        data = shop.client.query(PUBLICATIONS, {"after": cursor}, path="publications")
        page = as_object(data.get("publications"), "publications")
        for node in objects(page.get("nodes"), "publications"):
            listed = as_object(node.get("channels"), "channels")
            if next_cursor(listed, set(), "channels") is not None:
                raise SourceError("A publication has more than one page of channels")
            found += 1
            yield parse_publication(shop_id, node)
        cursor = next_cursor(page, cursors, "publications")
        if cursor is None:
            break
    if not found:
        yield dlt.mark.materialize_table_schema()
