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
from concurrent.futures import ThreadPoolExecutor
from queue import Full, Queue
from threading import Event

from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.klaviyo.api import Entity, documents, records, resource_object

# Per table; list and segment membership read together make twice as many.
WORKERS = 4
_BUFFER = 32  # pages held at most
Row = dict[str, object]


def parent_ids(client: RESTClient, parent: Entity) -> list[str]:
    """Every record id of ``parent``."""
    params = {f"fields[{parent.type}]": "id"}
    return [
        str(resource_object(record).get("id"))
        for document in documents(client, parent.path, params)
        for record in records(document)
    ]


def _pages(client: RESTClient, child: Entity, parent_id: str) -> Iterator[list[Row]]:
    for page in documents(client, child.under(parent_id), child.params()):
        yield [child.row(item, parent_id) for item in records(page)]


def members(
    connect: Callable[[], RESTClient], child: Entity, parent: Entity
) -> Iterator[Row]:
    """Every record of ``child`` under each record of ``parent``, which is
    read for its ids and not stored."""
    ids = parent_ids(connect(), parent)
    found: Queue[list[Row] | BaseException | None] = Queue(_BUFFER)
    stop = Event()

    def put(item: list[Row] | BaseException | None) -> bool:
        """Queue ``item`` unless the reader stopped; whether it was queued."""
        while not stop.is_set():
            try:
                found.put(item, timeout=1)
            except Full:
                continue
            return True
        return False

    def read(parent_id: str) -> None:
        """One list's pages, then None for done."""
        try:
            for rows in _pages(connect(), child, parent_id):
                if not put(rows):
                    return
        except Exception as error:  # noqa: BLE001  # The reader re-raises it.
            _ = put(error)
        _ = put(None)

    pool = ThreadPoolExecutor(WORKERS, thread_name_prefix=child.table)
    for parent_id in ids:
        _ = pool.submit(read, parent_id)
    try:
        remaining = len(ids)
        while remaining:
            item = found.get()
            if item is None:
                remaining -= 1
            elif isinstance(item, BaseException):
                raise item
            else:
                yield from item
    finally:
        # Lists not started are dropped; started ones stop at their next page.
        stop.set()
        pool.shutdown(cancel_futures=True)
