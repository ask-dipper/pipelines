"""Shop identity and paging shared by the Shopify sources."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import datetime
from functools import cached_property

from analytics_ingestion.shopify.client import (
    Budget,
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    objects,
    required_instant,
    required_str,
)
from analytics_ingestion.shopify.queries import SHOP_IDENTITY, format_instant
from analytics_ingestion.shopify.settings import ShopifyCredentials

# Fulfillment orders are filtered by these scopes rather than refused, so a
# missing grant would silently drop them.
REQUIRED_SCOPES = frozenset(
    {
        "read_orders",
        "read_all_orders",
        # An order's retail location is a Location object.
        "read_locations",
        "read_merchant_managed_fulfillment_orders",
        "read_third_party_fulfillment_orders",
    }
)

# Nodes one search reads before a new one starts, below Shopify's 25,000-node
# cursor limit by more than a page.
RESTART_AFTER = 20_000
# Where a node of each connection listed by creation time holds it.
CREATED_AT = {
    "orders": ("createdAt",),
    "discountNodes": ("discount", "createdAt"),
    "codeDiscountNodes": ("discount", "createdAt"),
}


def shop_identity(
    client: ShopifyClient, required: frozenset[str] = REQUIRED_SCOPES
) -> str:
    """Shop ID after checking the credential reaches the configured shop and
    holds the ``required`` scopes."""
    data = client.query(SHOP_IDENTITY, path="identity")
    shop = as_object(data.get("shop"), "shop")
    installation = as_object(data.get("currentAppInstallation"), "installation")
    scopes = frozenset(
        required_str(scope, "handle")
        for scope in objects(installation.get("accessScopes"), "accessScopes")
    )
    domain = required_str(shop, "myshopifyDomain")
    if domain != client.shop_domain:
        raise SourceError("Credential reached a different shop than configured")
    missing = required - scopes
    if missing:
        raise SourceError(f"Missing required scopes: {', '.join(sorted(missing))}")
    return gid(shop.get("id"), "Shop", "shop.id")


@dataclass
class Shop:
    """The configured shop: one client, and the shop's ID once the credential
    is checked to reach it with the ``scopes`` a source needs."""

    credentials: ShopifyCredentials
    scopes: frozenset[str]
    limits: ExecutionLimits
    transport: Transport | None
    sleeper: Callable[[float], None]

    @cached_property
    def client(self) -> ShopifyClient:
        return ShopifyClient(
            self.credentials.shop_domain,
            self.credentials.access_token,
            Budget(self.limits, sleeper=self.sleeper),
            self.transport,
        )

    @cached_property
    def shop_id(self) -> str:
        return shop_identity(self.client, self.scopes)


def next_cursor(page: JsonObject, seen: set[str], label: str) -> str | None:
    """Cursor for the following page, or None after an explicit final page.

    Only a boolean ``hasNextPage`` is accepted: a missing or malformed value
    could otherwise make a truncated child set look authoritative.
    """
    info = as_object(page.get("pageInfo"), "pageInfo")
    more = info.get("hasNextPage")
    if not isinstance(more, bool):
        raise SourceError(f"Invalid {label} pageInfo")
    if not more:
        return None
    cursor = required_str(info, "endCursor")
    if cursor in seen:
        raise SourceError(f"Nonadvancing {label} cursor")
    seen.add(cursor)
    return cursor


def nodes(
    fetch: Callable[[str | None], JsonObject | None],
    label: str,
    after: str | None = None,
) -> Iterator[JsonObject]:
    """Every node of the ``label`` connection, page by page from the one after
    ``after``. ``fetch`` reads the connection's page after a cursor, or returns
    None when the node that holds the connection has gone, which ends it."""
    cursors: set[str] = set() if after is None else {after}
    while True:
        page = fetch(after)
        if page is None:
            return
        yield from objects(page.get("nodes"), label)
        after = next_cursor(page, cursors, label)
        if after is None:
            return


def listing(
    client: ShopifyClient, document: str, label: str, search: str
) -> Iterator[JsonObject]:
    """Every node of the ``label`` connection matching ``search``, once each.

    A document sorts the connections in ``CREATED_AT`` by creation time, which
    their IDs do not follow, and others by ID. A search follows its cursor,
    and after ``RESTART_AFTER`` nodes, below Shopify's 25,000-node cursor
    limit, a new search starts after the last ID read (``id:>N``) or at the
    last creation second read (``created_at:>=``), skipping the nodes of that
    second already read. A node out of that order, or a search that brings no
    new node, fails the read rather than skip a node or read forever.
    """

    def fetch(term: str, after: str | None) -> JsonObject:
        variables = {"search": f"{search} {term}".strip(), "after": after}
        data = client.query(document, variables, path=f"{label}_page")
        return as_object(data.get(label), label)

    path = CREATED_AT.get(label)
    if path is None:
        return _sorted(fetch, label, lambda node: _number(node, label), after_id)
    return _sorted(fetch, label, lambda node: _created(node, path), _from_second)


def _sorted[K: (int, datetime)](
    fetch: Callable[[str, str | None], JsonObject],
    label: str,
    key: Callable[[JsonObject], K],
    restart: Callable[[K | None], str],
) -> Iterator[JsonObject]:
    """The nodes of searches sorted by ``key``, each search narrowed by
    ``restart(last key read)``; ``read`` holds the IDs read with that key."""
    top: K | None = None
    read: set[str] = set()
    while True:
        term, after, cursors = restart(top), None, set[str]()
        listed, fresh = 0, False
        while listed < RESTART_AFTER:
            page = fetch(term, after)
            nodes = objects(page.get("nodes"), label)
            for node in nodes:
                identity, value = required_str(node, "id"), key(node)
                if top is not None and value < top:
                    raise SourceError(f"{label} did not come in sorted order")
                if value != top:
                    top, read = value, set()
                elif identity in read:
                    continue
                read.add(identity)
                fresh = True
                yield node
            after = next_cursor(page, cursors, label)
            if after is None:
                return
            if not nodes:
                raise SourceError(f"A page of {label} was empty but not the last")
            listed += len(nodes)
        if not fresh:
            raise SourceError(f"A search of {label} brought no new node")


def after_id(top: int | None) -> str:
    """Start without an ID filter. Only a real paging boundary belongs in a search."""
    return f"id:>{top}" if top else ""


def _from_second(top: datetime | None) -> str:
    """Every node created in or after ``top``'s second."""
    if top is None:
        return ""
    return f'created_at:>="{format_instant(top.replace(microsecond=0))}"'


def _created(node: JsonObject, path: tuple[str, ...]) -> datetime:
    for name in path[:-1]:
        node = as_object(node.get(name), name)
    return required_instant(node, path[-1])


def _number(node: JsonObject, label: str) -> int:
    number = required_str(node, "id").rsplit("/", 1)[-1]
    if not number.isdecimal():
        raise SourceError(f"Invalid {label} ID")
    return int(number)
