"""Reads of one root connection by ``updated_at``, shared by the sources that
page a connection sorted by it (customers, products, collections).

``WindowRoots`` reads the root nodes of a window. ``follow`` reads the rest of
a nested connection whose first page came with its parent.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    parse_instant,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import Window
from analytics_ingestion.shopify.queries import format_instant

# Shopify cannot page past about 25,000 nodes of one connection.
MAX_WINDOW_NODES = 25_000


def updated_at(node: JsonObject) -> datetime:
    return parse_instant(required_str(node, "updatedAt"), "updatedAt")


@dataclass
class WindowRoots:
    """Root nodes of ``connection`` updated in a window.

    ``document`` is the page query; it takes ``$search`` and ``$after`` and
    sorts by ``updated_at``. ``stamp`` reads a node's ``updatedAt``, and
    ``search`` adds terms to every read. ``pages`` and ``outside_window``
    count what the reads saw."""

    client: ShopifyClient
    connection: str
    document: str
    cap: int = MAX_WINDOW_NODES
    stamp: Callable[[JsonObject], datetime] = updated_at
    search: str = ""
    pages: int = 0
    outside_window: int = 0

    def read(self, window: Window) -> Iterator[list[JsonObject]]:
        """The window's nodes, in batches (a ``start`` of None means all time).

        Shopify stops a connection near 25,000 nodes, sometimes without an
        error. Each read is therefore capped at ``cap`` nodes sorted by
        ``updated_at``. A capped read keeps only the nodes strictly before the
        second of its last node, and the next read starts at that second, so
        every record is read once and no read relies on a truncated cursor.
        If one second holds a whole cap of records the window cannot be
        split and the run fails."""
        start, end = window.start, window.end
        while True:
            roots, capped = self._fetch(start, end)
            floor = None
            if capped:
                floor = self.stamp(roots[-1]).replace(microsecond=0)
                roots = [r for r in roots if self.stamp(r) < floor]
                if not roots:
                    raise SourceError(
                        f"At least {self.cap} {self.connection} share one "
                        "updated_at second; the window cannot be split"
                    )
            kept: list[JsonObject] = []
            for node in roots:
                updated = self.stamp(node)
                if (window.start is None or window.start <= updated) and updated < end:
                    kept.append(node)
                else:
                    self.outside_window += 1
            yield kept
            if floor is None:
                return
            start = floor

    def _fetch(
        self, start: datetime | None, end: datetime
    ) -> tuple[list[JsonObject], bool]:
        """Nodes of one read in ascending ``updated_at`` order. The flag is
        true when the cap was reached, so the window may hold more."""
        search = f'updated_at:<"{format_instant(end)}"'
        if start is not None:
            search = f'updated_at:>="{format_instant(start)}" {search}'
        if self.search:
            search = f"{self.search} {search}"
        cursors: set[str] = set()
        cursor: str | None = None
        roots: list[JsonObject] = []
        previous: datetime | None = None
        label = self.connection
        while True:
            data = self.client.query(
                self.document,
                {"search": search, "after": cursor},
                path=f"{label}_page",
            )
            page = as_object(data.get(label), label)
            self.pages += 1
            for node in objects(page.get("nodes"), label):
                updated = self.stamp(node)
                if previous is not None and updated < previous:
                    raise SourceError(f"{label} page is not sorted by updated_at")
                previous = updated
                roots.append(node)
            if len(roots) >= self.cap:
                return roots, True
            cursor = next_cursor(page, cursors, label)
            if cursor is None:
                return roots, False


def follow(
    client: ShopifyClient,
    parent_id: str,
    name: str,
    parent: JsonObject,
    document: str,
    path: str,
    under: Sequence[str] = (),
) -> list[JsonObject] | None:
    """Every node of ``parent``'s ``name`` connection, or None if the parent
    vanished. ``document`` takes ``$id`` and ``$after`` and selects the
    connection under ``node(id: $id)``, inside the objects named by
    ``under``; ``parent`` is the innermost of those objects."""
    page = as_object(parent.get(name), name)
    nodes = objects(page.get("nodes"), name)
    cursors: set[str] = set()
    while (cursor := next_cursor(page, cursors, name)) is not None:
        data = client.query(document, {"id": parent_id, "after": cursor}, path=path)
        if data.get("node") is None:
            return None
        found = as_object(data.get("node"), path)
        if found.get("id") != parent_id:
            raise SourceError(f"{name} page returned another identity")
        for key in under:
            found = as_object(found.get(key), key)
        page = as_object(found.get(name), name)
        nodes.extend(objects(page.get("nodes"), name))
    return nodes
