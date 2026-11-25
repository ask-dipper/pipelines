"""Shopify inventory, read whole by every load (ADR 0058).

``windowed()`` is the source: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator.

Every table is a snapshot: locations, inventory items with their customs
codes, inventory levels, transfers with their tags, line items and shipments,
and shipments with their line items. Shopify does not advance a level's
``updatedAt`` for every stock change, and transfers and shipments have no
``updatedAt``, so nothing can select only what changed. A load reads every
record, levels location by location, reads every nested connection to its
last page, and replaces each table it selects. The raw tables hold inventory
as Shopify has it now: a deleted record is gone. A load ignores its window.

A record or location deleted while it is read is left out. A node that breaks
the field contract fails the load, since it means the API changed.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.extract import Shop, next_cursor
from analytics_ingestion.shopify.graphql import follow, follow_query
from analytics_ingestion.shopify.inventory_model import (
    ITEM_COLUMNS,
    ITEM_NESTED_TABLES,
    ITEMS_TABLE,
    LEVEL_COLUMNS,
    LEVELS_TABLE,
    LOCATION_COLUMNS,
    LOCATIONS_TABLE,
    SHIPMENT_COLUMNS,
    SHIPMENT_NESTED_TABLES,
    SHIPMENTS_TABLE,
    TABLE_DESCRIPTIONS,
    TRANSFER_COLUMNS,
    TRANSFER_NESTED_TABLES,
    TRANSFERS_TABLE,
)
from analytics_ingestion.shopify.inventory_parse import (
    parse_item,
    parse_level,
    parse_location,
    parse_shipment,
    parse_transfer,
)
from analytics_ingestion.shopify.inventory_queries import (
    ITEMS,
    LEVELS,
    LOCATION_IDS,
    LOCATIONS,
    SHIPMENTS,
    TRANSFERS,
    Listing,
)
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
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_inventory"
REQUIRED_SCOPES = frozenset(
    {
        "read_inventory",
        "read_inventory_shipments",
        "read_inventory_transfers",
        "read_locations",
        "read_products",
    }
)
# Runaway guards for one load; not a freshness target.
LIMITS = ExecutionLimits(
    max_requests=50_000, max_source_bytes=1024**3, max_active_seconds=3600
)
Children = Mapping[tuple[str, ...], Sequence[Column]]
Parse = Callable[[str, JsonObject], Row]


@dataclass(frozen=True)
class Entity:
    """One table: how to read its records, parse them and where they land."""

    listing: Listing
    table: str
    key: str
    columns: Sequence[Column]
    nested: Children
    parse: Parse

    @property
    def manifest(self) -> Table:
        """The snapshot table keyed on the shop and ``key``, with its children."""
        return Table(
            self.table,
            ("shop_id", self.key),
            window_field=None,
            description=TABLE_DESCRIPTIONS[self.table],
            nested={
                "__".join((self.table, *path)): [(c.name, c.data_type) for c in cols]
                for path, cols in self.nested.items()
            },
        )


ENTITIES = (
    Entity(
        LOCATIONS, LOCATIONS_TABLE, "location_id", LOCATION_COLUMNS, {}, parse_location
    ),
    Entity(
        ITEMS,
        ITEMS_TABLE,
        "inventory_item_id",
        ITEM_COLUMNS,
        ITEM_NESTED_TABLES,
        parse_item,
    ),
    Entity(LEVELS, LEVELS_TABLE, "inventory_level_id", LEVEL_COLUMNS, {}, parse_level),
    Entity(
        TRANSFERS,
        TRANSFERS_TABLE,
        "inventory_transfer_id",
        TRANSFER_COLUMNS,
        TRANSFER_NESTED_TABLES,
        parse_transfer,
    ),
    Entity(
        SHIPMENTS,
        SHIPMENTS_TABLE,
        "inventory_shipment_id",
        SHIPMENT_COLUMNS,
        SHIPMENT_NESTED_TABLES,
        parse_shipment,
    ),
)
# The manifest: what this source can load, for any orchestrator.
TABLES = tuple(entity.manifest for entity in ENTITIES)


def windowed(
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> WindowedSource:
    """Inventory behind the ``kit.windowed`` interface; tests pass a fake
    ``transport``."""

    def opened(env: Mapping[str, str]) -> Pipeline:
        return pipeline(settings_from_env(env, SOURCE), "inventory")

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        del start, end  # Every table is a snapshot.
        settings = settings_from_env(env, SOURCE)
        return inventory(Shop(settings, REQUIRED_SCOPES, LIMITS, transport, sleeper))

    return WindowedSource(SOURCE, TABLES, opened, read)


@dlt.source(name=SOURCE)
def inventory(shop: Shop) -> list[DltResource]:
    return [_replaced(entity, _records(shop, entity)) for entity in ENTITIES]


def _replaced(entity: Entity, rows: Iterator[object]) -> DltResource:
    """``entity``'s table and its children, replaced in full by each load."""
    return dlt.resource(
        rows,
        name=entity.table,
        write_disposition="replace",
        primary_key=["shop_id", entity.key],
        columns=column_hints(entity.columns),
        nested_hints={
            path: {"columns": column_hints(declared)}
            for path, declared in entity.nested.items()
        },
        schema_contract=SCHEMA_CONTRACT,
    )


def _records(shop: Shop, entity: Entity) -> Iterator[object]:
    """Every record of ``entity`` with all of its children, parsed. With none,
    the table is still replaced, by an empty one."""
    shop_id = shop.shop_id
    client = shop.client
    listing = entity.listing
    scopes: Sequence[str | None] = [None]
    if listing.scope is not None:
        scopes = [
            required_str(node, "id")
            for node in _nodes(client, LOCATION_IDS, "locations")
        ]
    found = 0
    for scope in scopes:
        for node in _nodes(client, listing.page_query, listing.connection, scope):
            whole = _complete(client, node, listing)
            if whole is None:
                continue
            found += 1
            yield entity.parse(shop_id, whole)
    if not found:
        yield dlt.mark.materialize_table_schema()


def _nodes(
    client: ShopifyClient, document: str, name: str, scope: str | None = None
) -> Iterator[JsonObject]:
    """Every node of the ``name`` connection, page by page, under node
    ``scope`` if given. A scope deleted during the read has none."""
    cursors: set[str] = set()
    cursor: str | None = None
    while True:
        variables: dict[str, object] = {"after": cursor}
        if scope is not None:
            variables["id"] = scope
        data = client.query(document, variables, path=f"{name}_page")
        if scope is not None:
            if data.get("node") is None:
                return
            data = as_object(data.get("node"), name)
        page = as_object(data.get(name), name)
        yield from objects(page.get("nodes"), name)
        cursor = next_cursor(page, cursors, name)
        if cursor is None:
            return


def _complete(
    client: ShopifyClient, node: JsonObject, listing: Listing
) -> JsonObject | None:
    """``node`` with each nested connection replaced by all of its nodes, or
    None if it was deleted during the read."""
    node_id = required_str(node, "id")
    whole = dict(node)
    for name, connection in listing.nested.items():
        document = follow_query(listing.kind, name, connection)
        found = follow(client, node_id, name, node, document, f"{listing.kind}:{name}")
        if found is None:
            return None
        whole[name] = found
    return whole
