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
from collections.abc import Callable, Iterator, Mapping
from datetime import datetime

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    Transport,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import Shop, next_cursor, nodes
from analytics_ingestion.shopify.graphql import complete
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
)
from analytics_ingestion.shopify.pipeline import (
    Children,
    Row,
    nested_tables,
    pipeline,
    table_resource,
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
    PRODUCTS,
    PUBLICATIONS,
    Entity,
)
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_products"
REQUIRED_SCOPES = frozenset({"read_products", "read_publications"})
# Runaway guards for one load; not a freshness target.
LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=2 * 1024**3, max_active_seconds=4 * 3600
)
Parse = Callable[[str, JsonObject], Row]


def _table(name: str, key: str, children: Children) -> Table:
    """A snapshot table keyed on the shop and ``key``, with its children."""
    return Table(
        name,
        ("shop_id", key),
        window_field=None,
        description=TABLE_DESCRIPTIONS[name],
        nested=nested_tables(name, children),
    )


# The manifest: what this source can load, for any orchestrator.
TABLES = (
    _table(PRODUCTS_TABLE, "product_id", PRODUCT_NESTED_TABLES),
    _table(COLLECTIONS_TABLE, "collection_id", COLLECTION_NESTED_TABLES),
    _table(PUBLICATIONS_TABLE, "publication_id", PUBLICATION_NESTED_TABLES),
)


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
        settings = settings_from_env(env, SOURCE)
        return catalog(Shop(settings, REQUIRED_SCOPES, LIMITS, transport, sleeper))

    return WindowedSource(SOURCE, TABLES, opened, read)


@dlt.source(name=SOURCE)
def catalog(shop: Shop) -> list[DltResource]:
    return [
        table_resource(
            TABLES[0],
            PRODUCT_COLUMNS,
            _records(shop, PRODUCTS, parse_product),
            PRODUCT_NESTED_TABLES,
        ),
        table_resource(
            TABLES[1],
            COLLECTION_COLUMNS,
            _records(shop, COLLECTIONS, parse_collection),
            COLLECTION_NESTED_TABLES,
        ),
        table_resource(
            TABLES[2],
            PUBLICATION_COLUMNS,
            _publications(shop),
            PUBLICATION_NESTED_TABLES,
        ),
    ]


def _records(shop: Shop, entity: Entity, parse: Parse) -> Iterator[object]:
    """Every record of ``entity`` with all of its children, parsed."""
    shop_id = shop.shop_id
    client = shop.client
    label = entity.connection

    def page(after: str | None) -> JsonObject:
        data = client.query(entity.page_query, {"after": after}, path=f"{label}_page")
        return as_object(data.get(label), label)

    for node in nodes(page, label):
        whole = complete(client, node, entity.kind, entity.nested)
        if whole is not None:
            yield parse(shop_id, whole)


def _publications(shop: Shop) -> Iterator[object]:
    """Every publication of the shop with its sales channels."""
    shop_id = shop.shop_id

    def page(after: str | None) -> JsonObject:
        data = shop.client.query(PUBLICATIONS, {"after": after}, path="publications")
        return as_object(data.get("publications"), "publications")

    for node in nodes(page, "publications"):
        listed = as_object(node.get("channels"), "channels")
        if next_cursor(listed, set(), "channels") is not None:
            raise SourceError("A publication has more than one page of channels")
        yield parse_publication(shop_id, node)
