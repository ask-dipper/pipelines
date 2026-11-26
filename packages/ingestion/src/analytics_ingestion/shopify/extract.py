"""Shop identity and paging shared by the Shopify sources."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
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
    required_str,
)
from analytics_ingestion.shopify.queries import SHOP_IDENTITY
from analytics_ingestion.shopify.settings import Settings

# Fulfillment orders are filtered by these scopes rather than refused, so a
# missing grant would silently drop them.
REQUIRED_SCOPES = frozenset(
    {
        "read_orders",
        "read_all_orders",
        "read_merchant_managed_fulfillment_orders",
        "read_third_party_fulfillment_orders",
    }
)

# How far, in ID numbers, a new search starts behind the furthest ID read.
# Shopify lists orders created seconds apart up to 131,072 (2**17) out of
# numeric order, in steps of 32,768; this allows eight times that.
OVERLAP = 2**20
# Nodes one search reads before a new one starts, below Shopify's 25,000-node
# cursor limit by more than a page.
RESTART_AFTER = 20_000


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

    settings: Settings
    scopes: frozenset[str]
    limits: ExecutionLimits
    transport: Transport | None
    sleeper: Callable[[float], None]

    @cached_property
    def client(self) -> ShopifyClient:
        credentials = self.settings.credentials
        return ShopifyClient(
            credentials.shop_domain,
            credentials.access_token,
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


def listing(
    client: ShopifyClient, document: str, label: str, search: str
) -> Iterator[JsonObject]:
    """Every node of the ``label`` connection matching ``search``, once each,
    in Shopify's ID order (``by_id``)."""

    def fetch(term: str, after: str | None) -> JsonObject:
        variables = {"search": f"{search} {term}".strip(), "after": after}
        data = client.query(document, variables, path=f"{label}_page")
        return as_object(data.get(label), label)

    return by_id(fetch, label)


def by_id(
    fetch: Callable[[str, str | None], JsonObject | None],
    label: str,
    *,
    reverse: bool = False,
    read: Iterable[JsonObject] = (),
) -> Iterator[JsonObject]:
    """Every node of a connection sorted by ID, or by ID reversed, once each,
    leaving out the nodes already ``read``.

    ``fetch(term, after)`` is the page after cursor ``after`` of a search
    narrowed by the ID ``term``, or None once the connection's parent is gone.
    Shopify's ID order is not strictly numeric: nodes created moments apart
    can come a little out of order. So a search follows its own cursor, and
    before Shopify's 25,000-node cursor limit a new search starts ``OVERLAP``
    behind the furthest ID read and skips the IDs already read. A node further
    out of order than that, or a search that brings no new node, fails the
    read rather than skip a node or read forever.
    """
    sign = -1 if reverse else 1
    seen: set[int] = {sign * _number(node, label) for node in read}
    top = max(seen, default=None)
    while True:
        term = _restart(top, reverse)
        after: str | None = None
        cursors: set[str] = set()
        listed, fresh = 0, False
        while listed < RESTART_AFTER:
            page = fetch(term, after)
            if page is None:
                return
            nodes = objects(page.get("nodes"), label)
            for node in nodes:
                key = sign * _number(node, label)
                if key in seen:
                    continue
                if top is not None and key <= top - OVERLAP:
                    raise SourceError(
                        f"{label} came more than {OVERLAP} IDs out of order"
                    )
                seen.add(key)
                top = key if top is None else max(top, key)
                fresh = True
                yield node
            after = next_cursor(page, cursors, label)
            if after is None:
                return
            if not nodes:
                raise SourceError(f"A page of {label} was empty but not the last")
            listed += len(nodes)
        if not fresh or top is None:
            raise SourceError(f"A search of {label} brought no new node")
        seen = {key for key in seen if key > top - OVERLAP}


def _restart(top: int | None, reverse: bool) -> str:
    """The ID term of a search ``OVERLAP`` behind ``top``, the furthest ID
    read (negated when ``reverse``), or of the first search."""
    if top is None:
        return "id:>0"
    if reverse:
        return f"id:<{OVERLAP - top}"
    return f"id:>{max(top - OVERLAP, 0)}"


def _number(node: JsonObject, label: str) -> int:
    number = required_str(node, "id").rsplit("/", 1)[-1]
    if not number.isdecimal():
        raise SourceError(f"Invalid {label} ID")
    return int(number)
