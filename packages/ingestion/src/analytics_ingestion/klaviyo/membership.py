"""List and segment membership, read several lists at a time.

Klaviyo has no membership change feed, so membership reads every list's and
segment's profiles, 100 a page, each list's pages one after another. Read
one list at a time, a large account took over four hours, most of it
waiting on responses: Klaviyo allows about 700 of these requests a minute.
``members`` reads ``WORKERS`` lists at once, each on its own client, and
yields their rows as pages arrive. A bounded queue keeps only a few pages
in memory; dlt's session still waits out a rate limit, and any failed read
fails the whole read.
"""

from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from queue import Full, Queue
from threading import Event

from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.klaviyo.api import Entity, documents, records, resource_object

# Per table; list and segment membership read together make twice as many.
# One list read alone made about 0.9 requests a second on 2026-11-25, so ten
# stay under Klaviyo's limit of about 700 a minute for each endpoint.
WORKERS = 10
_BUFFER = 32  # pages held at most
Row = dict[str, object]


def parent_ids(client: RESTClient, parent: Entity) -> list[str]:
    """Every record id of ``parent``."""
    params = {f"fields[{parent.type}]": "id"}
    ids: dict[str, None] = {}
    for document in documents(client, parent.path, params):
        for record in records(document):
            identity = resource_object(record).get("id")
            if not isinstance(identity, str) or not identity.strip() or identity in ids:
                raise ValueError("Missing or repeated Klaviyo membership parent ID")
            ids[identity] = None
    return list(ids)


def _pages(client: RESTClient, child: Entity, parent_id: str) -> Iterator[list[Row]]:
    for page in documents(client, child.under(parent_id), child.params()):
        yield [child.row(item, parent_id) for item in records(page)]


Item = list[Row] | BaseException | None


class _Readers:
    """Threads that queue each list's pages, then None or the error that
    stopped the list, until the reader stops."""

    def __init__(self, connect: Callable[[], RESTClient], child: Entity) -> None:
        self.connect = connect
        self.child = child
        self.found: Queue[Item] = Queue(_BUFFER)
        self.stop = Event()

    def put(self, item: Item) -> bool:
        """Queue ``item`` unless the reader stopped; whether it was queued."""
        while not self.stop.is_set():
            try:
                self.found.put(item, timeout=1)
            except Full:
                continue
            return True
        return False

    def read(self, parent_id: str) -> None:
        for rows in _pages(self.connect(), self.child, parent_id):
            if not self.put(rows):
                return

    def finished(self, future: Future[None]) -> None:
        if not future.cancelled():
            _ = self.put(future.exception())

    def rows(self, lists: int) -> Iterator[Row]:
        """Rows as they arrive until ``lists`` lists finish; a list's error
        is raised here."""
        while lists:
            item = self.found.get()
            if item is None:
                lists -= 1
            elif isinstance(item, BaseException):
                raise item
            else:
                yield from item


def members(
    connect: Callable[[], RESTClient],
    child: Entity,
    parent: Entity,
    skipped: frozenset[str] = frozenset(),
) -> Iterator[Row]:
    """Every record of ``child`` under each record of ``parent``, which is
    read for its ids and not stored, except under the ``skipped`` ids."""
    ids = [i for i in parent_ids(connect(), parent) if i not in skipped]
    readers = _Readers(connect, child)
    pool = ThreadPoolExecutor(WORKERS, thread_name_prefix=child.table)
    for parent_id in ids:
        pool.submit(readers.read, parent_id).add_done_callback(readers.finished)
    try:
        yield from readers.rows(len(ids))
    finally:
        # Lists not started are dropped; started ones stop at their next page.
        readers.stop.set()
        pool.shutdown(cancel_futures=True)
