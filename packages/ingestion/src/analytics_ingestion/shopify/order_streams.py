"""Parallel sub-window streaming for Shopify orders and order IDs."""

from __future__ import annotations

import logging
import queue
import threading
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timedelta
from itertools import batched

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import listing, next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    objects,
    required_instant,
)
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.queries import (
    ID_PAGE_SIZE,
    PAGE_SIZE,
    format_instant,
    ids_newest_query,
    ids_page_query,
    orders_page_query,
    search_window,
)

LOG = logging.getLogger("analytics_ingestion.shopify")
# Windows wider than MIN_SLICE_SECONDS split into up to MAX_LISTING_SLICES
# disjoint updated_at sub-windows; pages complete in a bounded worker pool.
MIN_SLICE_SECONDS = 15 * 60
MAX_LISTING_SLICES = 8
COMPLETION_WORKERS = 12
MAX_INFLIGHT_PAGES = COMPLETION_WORKERS * 2
# Order ID snapshots split created_at spans >= MIN_ID_SLICE_SECONDS into up to
# MAX_ID_SLICES small work units (plus an open tail) fed to ID_WORKERS threads,
# newest first, so skewed recent order volume doesn't leave a solo straggler.
MIN_ID_SLICE_SECONDS = 3600
MAX_ID_SLICES = 64
ID_WORKERS = 16
MAX_INFLIGHT_ID_BATCHES = ID_WORKERS * 2


class _Done:
    """Sentinel placed on a stream queue once every worker has finished."""


_DONE = _Done()


def slices(
    start: datetime,
    end: datetime,
    min_seconds: int = MIN_SLICE_SECONDS,
    max_slices: int = MAX_LISTING_SLICES,
) -> list[tuple[datetime, datetime]]:
    """Disjoint half-open sub-windows covering ``[start, end)`` in whole seconds."""
    total = int((end - start).total_seconds())
    count = min(max_slices, max(1, total // min_seconds))
    if count <= 1:
        return [(start, end)]
    step, remainder = divmod(total, count)
    bounds: list[tuple[datetime, datetime]] = []
    cursor = start
    for index in range(count):
        nxt = cursor + timedelta(seconds=step + (index < remainder))
        bounds.append((cursor, nxt))
        cursor = nxt
    return bounds


class _SlotQueue[T]:
    """Bounded worker-to-generator handoff with cooperative stop on error."""

    def __init__(self, limit: int) -> None:
        self._items: queue.Queue[T | BaseException | _Done] = queue.Queue()
        self.stop = threading.Event()
        self._slots = threading.Semaphore(limit)

    def acquire(self) -> bool:
        while not self._slots.acquire(timeout=0.1):
            if self.stop.is_set():
                return False
        if self.stop.is_set():
            self._slots.release()
            return False
        return True

    def release(self) -> None:
        self._slots.release()

    def put(self, item: T) -> None:
        self._items.put(item)

    def finish(self) -> None:
        self._items.put(_DONE)

    def on_done(self, future: Future[None]) -> None:
        if not future.cancelled() and (exc := future.exception()) is not None:
            self.stop.set()
            self._items.put(exc)

    def drain(self, drive: Callable[[], None]) -> Iterator[T]:
        driver = threading.Thread(target=drive, daemon=True)
        driver.start()
        try:
            while not isinstance(item := self._items.get(), _Done):
                if isinstance(item, BaseException):
                    self.stop.set()
                    raise item
                self._slots.release()
                yield item
        finally:
            self.stop.set()
            driver.join()


def _wait_all(futures: Sequence[Future[None]]) -> None:
    for future in futures:
        _ = future.exception()


def stream_orders(
    client: ShopifyClient,
    windows: Sequence[str],
    retained: Callable[[JsonObject], bool],
    complete: Callable[[Sequence[JsonObject]], Iterator[Row]],
) -> Iterator[list[Row]]:
    """List ``windows`` concurrently and complete each page in a bounded pool."""
    handoff: _SlotQueue[list[Row]] = _SlotQueue(MAX_INFLIGHT_PAGES)
    lock = threading.Lock()
    completions: list[Future[None]] = []

    def complete_page(page: tuple[JsonObject, ...]) -> None:
        handed_off = False
        try:
            if handoff.stop.is_set():
                return
            handoff.put(list(complete(page)))
            handed_off = True
        finally:
            if not handed_off:
                handoff.release()

    def list_window(window: str, completers: ThreadPoolExecutor) -> None:
        found = listing(client, orders_page_query(), "orders", window)
        for page in batched(filter(retained, found), PAGE_SIZE):
            if not handoff.acquire():
                return
            future = completers.submit(complete_page, page)
            future.add_done_callback(handoff.on_done)
            with lock:
                completions.append(future)

    def drive() -> None:
        with (
            ThreadPoolExecutor(max_workers=len(windows)) as listers,
            ThreadPoolExecutor(max_workers=COMPLETION_WORKERS) as completers,
        ):
            lister_futures = [
                listers.submit(list_window, w, completers) for w in windows
            ]
            for future in lister_futures:
                future.add_done_callback(handoff.on_done)
            _wait_all(lister_futures)
            with lock:
                pending = list(completions)
            _wait_all(pending)
        handoff.finish()

    pages = orders_count = 0
    for rows in handoff.drain(drive):
        pages += 1
        orders_count += len(rows)
        yield rows
    LOG.info(
        "%d orders read in %d pages; Shopify %s",
        orders_count,
        pages,
        client.stats.summary(),
    )


def _newest_created(client: ShopifyClient, base: str) -> datetime:
    """When the newest order matching ``base`` was created. The caller has
    read a page of them with more to come, so an answer of none fails the
    read: a snapshot that ended there would prune every order after it."""
    data = client.query(ids_newest_query(), {"search": base}, path="ids_bounds")
    nodes = objects(as_object(data.get("orders"), "orders").get("nodes"), "orders")
    if not nodes:
        raise SourceError("Shopify listed orders but named no newest order")
    return required_instant(nodes[0], "createdAt")


def _continue_ids(
    client: ShopifyClient,
    base: str,
    after: str,
    retained: Callable[[JsonObject], bool],
) -> Iterator[str]:
    """Follow remaining ``order_ids`` pages sequentially from ``after``."""
    cursors: set[str] = {after}
    cursor: str | None = after
    while cursor is not None:
        data = client.query(
            ids_page_query(), {"search": base, "after": cursor}, path="orders_page"
        )
        page = as_object(data.get("orders"), "orders")
        for node in filter(retained, objects(page.get("nodes"), "orders")):
            yield gid(node.get("id"), "Order", "id")
        cursor = next_cursor(page, cursors, "orders")


def _id_searches(base: str, t0: datetime, t_end: datetime) -> list[str]:
    searches = [
        f"{base} {search_window('created_at', s, e)}".strip()
        for s, e in slices(t0, t_end, MIN_ID_SLICE_SECONDS, MAX_ID_SLICES)
    ]
    searches.append(f'{base} created_at:>="{format_instant(t_end)}"'.strip())
    return searches


def _ids_at_second(nodes: Sequence[JsonObject], second: datetime) -> frozenset[str]:
    return frozenset(
        gid(node.get("id"), "Order", "id")
        for node in nodes
        if required_instant(node, "createdAt").replace(microsecond=0) == second
    )


def _remaining_ids(
    client: ShopifyClient,
    base: str,
    first_page: tuple[str, Sequence[JsonObject]],
    retained: Callable[[JsonObject], bool],
) -> Iterator[str]:
    after, first_nodes = first_page
    t0 = required_instant(first_nodes[-1], "createdAt").replace(microsecond=0)
    newest = _newest_created(client, base)
    t_end = newest.replace(microsecond=0) + timedelta(seconds=1)
    if (t_end - t0).total_seconds() < MIN_ID_SLICE_SECONDS:
        yield from _continue_ids(client, base, after, retained)
        return
    seen_at_t0 = _ids_at_second(first_nodes, t0)
    for batch in _parallel_id_batches(
        client, _id_searches(base, t0, t_end), retained, seen_at_t0
    ):
        yield from batch


def stream_ids(
    client: ShopifyClient,
    shop_id: str,
    base: str,
    retained: Callable[[JsonObject], bool],
) -> Iterator[tuple[str, str]]:
    """Every retained ``(shop_id, order_id)``, parallelized across ``created_at``."""
    data = client.query(
        ids_page_query(), {"search": base, "after": None}, path="orders_page"
    )
    page = as_object(data.get("orders"), "orders")
    first_nodes = objects(page.get("nodes"), "orders")
    total = 0
    for node in filter(retained, first_nodes):
        total += 1
        yield shop_id, gid(node.get("id"), "Order", "id")
    after = next_cursor(page, set(), "orders")
    if after is None or not first_nodes:
        return
    for order_id in _remaining_ids(client, base, (after, first_nodes), retained):
        total += 1
        yield shop_id, order_id
    LOG.info("%d order IDs read; Shopify %s", total, client.stats.summary())


def _parallel_id_batches(
    client: ShopifyClient,
    searches: Sequence[str],
    retained: Callable[[JsonObject], bool],
    seen_at_t0: frozenset[str],
) -> Iterator[list[str]]:
    handoff: _SlotQueue[list[str]] = _SlotQueue(MAX_INFLIGHT_ID_BATCHES)

    def read_slice(index: int, search: str) -> None:
        skip = seen_at_t0 if index == 0 else frozenset[str]()
        found = listing(client, ids_page_query(), "orders", search)
        for chunk in batched(filter(retained, found), ID_PAGE_SIZE):
            ids = [
                oid
                for node in chunk
                if (oid := gid(node.get("id"), "Order", "id")) not in skip
            ]
            if not ids:
                continue
            if not handoff.acquire():
                return
            handoff.put(ids)

    def drive() -> None:
        with ThreadPoolExecutor(max_workers=min(ID_WORKERS, len(searches))) as pool:
            futures = [
                pool.submit(read_slice, idx, term)
                for idx, term in reversed(list(enumerate(searches)))
            ]
            for future in futures:
                future.add_done_callback(handoff.on_done)
            for future in futures:
                _ = future.exception()
        handoff.finish()

    yield from handoff.drain(drive)
