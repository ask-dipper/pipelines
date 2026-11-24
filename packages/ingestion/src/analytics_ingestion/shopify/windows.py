"""Reads of one root connection by ``updated_at``, shared by the sources that
page a connection sorted by it (customers, products, collections, discounts).

``WindowRoots`` reads the root nodes of a window. ``follow`` reads the rest of
a nested connection whose first page came with its parent. ``RootReader`` is
the cycle's reader over ``WindowRoots``; ``StableRootReader`` adds the
completion of each record with its children as one version.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from itertools import batched

from analytics_ingestion.shopify.client import ExecutionLimits, ShopifyClient
from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    parse_instant,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import Page, Tally, Window
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.queries import format_instant
from analytics_ingestion.shopify.rejects import Reject

# Shopify cannot page past about 25,000 nodes of one connection.
MAX_WINDOW_NODES = 25_000
# Each root reader holds one page; these stop a runaway reader.
READER_LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=2 * 1024**3, max_active_seconds=4 * 3600
)
# Longer than any sweep can run (``READER_LIMITS``).
SWEEP_MARGIN = timedelta(days=1)
# Reads of one record before a run gives up on a record that keeps changing.
STABLE_READS = 3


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
        """Nodes of one read, which Shopify sorts by ``updated_at``. The flag
        is true when the cap was reached, so the window may hold more.

        Shopify's sort can disagree with the ``updatedAt`` a node reports
        (``codeDiscountNodes`` does), which is harmless when the read is
        whole. A capped read is split at its last node, so it must be sorted."""
        search = f'updated_at:<"{format_instant(end)}"'
        if start is not None:
            search = f'updated_at:>="{format_instant(start)}" {search}'
        if self.search:
            search = f"{self.search} {search}"
        cursors: set[str] = set()
        cursor: str | None = None
        roots: list[JsonObject] = []
        previous: datetime | None = None
        ordered = True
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
                ordered = ordered and (previous is None or previous <= updated)
                previous = updated
                roots.append(node)
            if len(roots) >= self.cap:
                if not ordered:
                    raise SourceError(f"{label} page is not sorted by updated_at")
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


def sweep_end(end: datetime) -> datetime:
    """An end past any change made while the run reads, so a record that
    moves to the end of the connection is still read."""
    return max(end, datetime.now(UTC).replace(microsecond=0)) + SWEEP_MARGIN


class RootReader(ABC):
    """The cycle's reader (``load_cycle.Reader``) of one root connection, in
    batches of ``page_size`` records. ``by_id`` reads records by ``$ids``,
    ``ids_per_read`` at a time. A subclass completes each batch.

    With ``sweep_past_end`` a sweep reads past the run's end
    (``sweep_end``): a record Shopify changes while the sweep runs moves
    there, so the sweep still sees every record that exists. One per
    client."""

    def __init__(
        self,
        client: ShopifyClient,
        shop_id: str,
        roots: WindowRoots,
        page_size: int,
        by_id: str,
        *,
        ids_per_read: int | None = None,
        sweep_past_end: bool = True,
    ) -> None:
        self.client = client
        self.shop_id = shop_id
        self.roots = roots
        self.page_size = page_size
        self.by_id = by_id
        self.ids_per_read = ids_per_read or page_size
        self.sweep_past_end = sweep_past_end
        self.rejects: list[Reject] = []
        self.records = 0
        self.pages = 0
        self.moved = 0

    def read(self, window: Window) -> Iterator[Page]:
        """Records updated in the window (a ``start`` of None means all time)."""
        if window.start is None and self.sweep_past_end:
            window = replace(window, end=sweep_end(window.end))
        for kept in self.roots.read(window):
            for batch in batched(kept, self.page_size):
                yield self._complete(batch)

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        """Current versions of these records; a deleted record is absent."""
        for batch in batched(ids, self.ids_per_read):
            nodes = self._by_id(batch)
            self.pages += 1
            yield self._complete([n for n in nodes if n is not None])

    def tally(self) -> Tally:
        return Tally(
            records=self.records,
            pages=self.pages + self.roots.pages,
            moved=self.moved,
            outside_window=self.roots.outside_window,
            rejects=self.rejects,
        )

    def _by_id(self, ids: Sequence[str]) -> list[JsonObject | None]:
        return self.client.nodes(self.by_id, ids, path=f"{self.roots.connection}_by_id")

    @abstractmethod
    def _complete(self, roots: Sequence[JsonObject]) -> Page:
        """Parsed rows of the ``roots`` read whole; counts the rest."""


class StableRootReader(RootReader):
    """A root reader that completes each record with all of its children as
    one version, and parses it with ``parse``. A subclass supplies the
    children (``_children``), reading the rest of each connection with
    ``_rest``."""

    def __init__(
        self,
        client: ShopifyClient,
        shop_id: str,
        roots: WindowRoots,
        page_size: int,
        by_id: str,
        parse: Callable[[str, JsonObject], Row],
    ) -> None:
        super().__init__(client, shop_id, roots, page_size, by_id)
        self.parse = parse
        self._followed = False

    def _complete(self, roots: Sequence[JsonObject]) -> Page:
        observed_at = datetime.now(UTC)
        complete: Page = []
        for root in roots:
            whole = self._whole(root)
            if whole is None:
                self.moved += 1
                continue
            try:
                row = self.parse(self.shop_id, whole)
            except ContractError as error:
                self.rejects.append(
                    Reject(
                        required_str(whole, "id"),
                        self.roots.stamp(whole),
                        f"contract: {error}",
                    )
                )
                continue
            self.records += 1
            complete.append((row, observed_at))
        return complete

    def _whole(self, root: JsonObject) -> JsonObject | None:
        """One version of ``root`` with all of its children, or None if the
        record vanished or kept changing.

        Children beyond a first page come from later requests. The record is
        then read again: if it changed meanwhile, the children may belong to
        two versions, so the new version is completed instead."""
        stamp = self.roots.stamp
        for _ in range(STABLE_READS):
            self._followed = False
            whole = self._children(root)
            if whole is None or not self._followed:
                return whole
            [current] = self._by_id([required_str(root, "id")])
            if current is None:
                return None
            if stamp(current) == stamp(root):
                return whole
            root = current
        return None

    def _rest(
        self,
        node_id: str,
        name: str,
        parent: JsonObject,
        document: str,
        path: str,
        under: Sequence[str] = (),
    ) -> list[JsonObject] | None:
        """Every node of ``parent``'s ``name`` connection (``follow``), noting
        when it took more than the first page."""
        page = as_object(as_object(parent.get(name), name).get("pageInfo"), name)
        self._followed = self._followed or page.get("hasNextPage") is True
        return follow(self.client, node_id, name, parent, document, path, under)

    @abstractmethod
    def _children(self, node: JsonObject) -> JsonObject | None:
        """``node`` with each nested connection replaced by all of its nodes,
        or None if the record vanished during the read."""
