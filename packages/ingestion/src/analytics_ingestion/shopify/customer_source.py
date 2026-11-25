"""Shopify customers, read by update window (ADR 0058).

``windowed()`` is the source: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator; the client's
``collect_tax_id`` and ``approved_metafields`` settings arrive as arguments.

* ``customers`` holds each customer's profile with its tax exemptions,
  addresses, tags, approved metafields and B2B contacts. A load reads every
  customer Shopify's ``updated_at`` search puts in its window, follows each
  nested connection to its last page, and merges the customer on its key as
  Shopify has it now.
* ``customer_summaries`` lists every customer Shopify has now, with Shopify's
  order count, spend and statistics, which change without ``updated_at``.
  Replaced by each load, it prunes ``customers``: a customer it no longer
  lists has been deleted in Shopify, and the load deletes its profile and
  children (``kit.prune``).
* ``customer_field_access`` is each field group's access, replaced by each
  load. Each load probes every group with a one-customer query and reads
  only the ones Shopify grants, so a denied group is NULL, never a failure.

Every listing is sorted by ID and each page is a new search after the last
ID read, so no read relies on a cursor past Shopify's 25,000-node limit. A
customer deleted during the read is left out. A customer that breaks the
field contract fails the load, since it means the API changed. Log and error
text never contains customer values.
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
from analytics_ingestion.shopify.customer_model import (
    ACCESS_COLUMNS,
    ACCESS_TABLE,
    CUSTOMER_COLUMNS,
    EXCLUDED_GROUPS,
    NESTED_TABLES,
    ROOT_TABLE,
    SUMMARIES_TABLE,
    SUMMARY_COLUMNS,
    TABLE_DESCRIPTIONS,
    ApprovedMetafields,
)
from analytics_ingestion.shopify.customer_parse import parse_customer, parse_summary
from analytics_ingestion.shopify.customer_queries import (
    ALL_RECORDED_GROUPS,
    PROBED_GROUPS,
    address_page_query,
    customers_page_query,
    metafield_page_query,
    probe_query,
    role_page_query,
    summaries_page_query,
)
from analytics_ingestion.shopify.errors import AccessDenied, QueryRejected
from analytics_ingestion.shopify.extract import Shop, listing
from analytics_ingestion.shopify.graphql import follow
from analytics_ingestion.shopify.jsonvalue import JsonObject, objects, required_str
from analytics_ingestion.shopify.pipeline import Row, pipeline, table_resource
from analytics_ingestion.shopify.queries import search_window
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_customers"
REQUIRED_SCOPES = frozenset({"read_customers"})
# Runaway guards for one load; not a freshness target.
LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=4 * 1024**3, max_active_seconds=6 * 3600
)
KEY = ("shop_id", "customer_id")

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        ROOT_TABLE,
        KEY,
        "updated_at",
        TABLE_DESCRIPTIONS[ROOT_TABLE],
        nested={
            "__".join((ROOT_TABLE, *path)): [(c.name, c.data_type) for c in cols]
            for path, cols in NESTED_TABLES.items()
        },
    ),
    Table(
        SUMMARIES_TABLE,
        KEY,
        None,
        TABLE_DESCRIPTIONS[SUMMARIES_TABLE],
        prunes=ROOT_TABLE,
    ),
    Table(
        ACCESS_TABLE,
        ("shop_id", "field_group"),
        None,
        TABLE_DESCRIPTIONS[ACCESS_TABLE],
    ),
)


def windowed(
    collect_tax_id: bool = False,
    approved_metafields: ApprovedMetafields = frozenset(),
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> WindowedSource:
    """Customers behind the ``kit.windowed`` interface. Only metafields whose
    exact ``(namespace, key)`` is approved keep their values; tests pass a
    fake ``transport``."""

    def opened(env: Mapping[str, str]) -> Pipeline:
        return pipeline(settings_from_env(env, SOURCE), "customers")

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        settings = settings_from_env(env, SOURCE)
        shop = Shop(settings, REQUIRED_SCOPES, LIMITS, transport, sleeper)
        access = probe_groups(shop, collect_tax_id)
        reader = Reader(shop, access, approved_metafields)
        return customers(reader, start, end)

    return WindowedSource(SOURCE, TABLES, opened, read)


def probe_groups(shop: Shop, collect_tax_id: bool) -> dict[str, str]:
    """Access status per field group; only ``available`` groups are read."""
    _ = shop.shop_id  # Checks the shop and scopes before any probe.
    status: dict[str, str] = {"profile": "available"}
    for group in PROBED_GROUPS:
        if group == "tax_id" and not collect_tax_id:
            status[group] = "excluded"
            continue
        try:
            _ = shop.client.query(probe_query(group), path=f"probe:{group}")
            status[group] = "available"
        except AccessDenied:
            status[group] = "access_denied"
        except QueryRejected:
            status[group] = "unsupported"
    for group in EXCLUDED_GROUPS:
        status[group] = "excluded"
    return status


class Reader:
    """Reads one shop's customers with the field groups it was granted."""

    def __init__(
        self, shop: Shop, access: dict[str, str], approved: ApprovedMetafields
    ) -> None:
        self.shop = shop
        self.access = access
        self.groups = frozenset(g for g, s in access.items() if s == "available")
        self.approved = approved

    def customers(self, window: str) -> Iterator[Row]:
        """Every customer the search puts in the window, with every child."""
        client = self.shop.client
        document = customers_page_query(self.groups)
        for node in listing(client, document, "customers", window):
            row = self._complete(client, node)
            if row is not None:
                yield row

    def summaries(self) -> Iterator[Row]:
        """Every customer Shopify has now, with its granted summaries."""
        document = summaries_page_query(self.groups)
        for node in listing(self.shop.client, document, "customers", ""):
            yield parse_summary(self.shop.shop_id, node, self.groups)

    def field_access(self) -> Iterator[Row]:
        shop_id = self.shop.shop_id
        for group in ALL_RECORDED_GROUPS:
            status = self.access.get(group, "unsupported")
            yield {"shop_id": shop_id, "field_group": group, "status": status}

    def _complete(self, client: ShopifyClient, node: JsonObject) -> Row | None:
        """``node`` parsed with all of its children, or None if the customer
        was deleted during the read."""
        customer_id = required_str(node, "id")
        children: dict[str, list[JsonObject]] = {"addressesV2": [], "metafields": []}
        for name, group, document in (
            ("addressesV2", "addresses", address_page_query()),
            ("metafields", "metafields", metafield_page_query()),
        ):
            if group in self.groups:
                found = follow(
                    client, customer_id, name, node, document, f"customer:{name}"
                )
                if found is None:
                    return None
                children[name] = found
        contacts: list[tuple[JsonObject, list[JsonObject]]] = []
        if "company_contacts" in self.groups:
            for contact in objects(node.get("companyContactProfiles"), "contacts"):
                contact_id = required_str(contact, "id")
                roles = follow(
                    client,
                    contact_id,
                    "roleAssignments",
                    contact,
                    role_page_query(),
                    "customer:roleAssignments",
                )
                if roles is None:
                    return None
                contacts.append((contact, roles))
        return parse_customer(
            self.shop.shop_id,
            node,
            self.groups,
            children["addressesV2"],
            children["metafields"],
            contacts,
            approved_metafields=self.approved,
        )


@dlt.source(name=SOURCE)
def customers(reader: Reader, start: datetime, end: datetime) -> list[DltResource]:
    window = search_window("updated_at", start, end)
    return [
        table_resource(
            TABLES[0], CUSTOMER_COLUMNS, reader.customers(window), NESTED_TABLES
        ),
        table_resource(TABLES[1], SUMMARY_COLUMNS, reader.summaries()),
        table_resource(TABLES[2], ACCESS_COLUMNS, reader.field_access()),
    ]
