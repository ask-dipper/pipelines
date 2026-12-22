"""Bounded concurrent Klaviyo GETs; one stream per selected resource."""

from collections.abc import Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timedelta
from itertools import pairwise

from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.klaviyo.api import (
    Settings,
    documents,
    more_pages,
    records,
    resource_object,
    rest_client,
)
from analytics_ingestion.klaviyo.events import PROFILES, pages, selected_metrics


def event_pages(
    client: RESTClient,
    settings: Settings,
    window: tuple[datetime, datetime],
) -> Iterator[dict[str, object]]:
    """Optionally overlap independent GETs. Keep a single dlt stream and writer."""
    readers = settings.event_readers
    metrics = selected_metrics(client, settings)
    start, end = window
    seconds = (end - start) // timedelta(seconds=1)
    # Only split at whole seconds. Preserve serial behavior for shorter windows.
    if start.microsecond or end.microsecond:
        readers = 1
    readers = min(readers, seconds // 3600)
    if readers < 2:
        yield from pages(client, window, metrics)
        return

    def part(i: int) -> Iterator[dict[str, object]]:
        left = start + timedelta(seconds=seconds * i // readers)
        right = start + timedelta(seconds=seconds * (i + 1) // readers)
        yield from pages(rest_client(settings.api_key), (left, right), metrics)

    # One pending page per reader, regardless of the number of events. Each
    # page keeps its included attributions. Any failed page aborts the load.
    with ThreadPoolExecutor(readers, thread_name_prefix="klaviyo_events") as pool:
        streams = [part(i) for i in range(readers)]
        pending = {pool.submit(next, stream, None): stream for stream in streams}
        while pending:
            ready, _ = wait(pending, return_when=FIRST_COMPLETED)
            for task in ready:
                stream = pending.pop(task)
                page = task.result()
                if page is not None:
                    yield page
                    pending[pool.submit(next, stream, None)] = stream


def profile_ids(
    client: RESTClient, settings: Settings
) -> Iterator[list[dict[str, object]]]:
    if settings.profile_readers == 2:
        yield from _paired_profile_ids(
            rest_client(settings.api_key), rest_client(settings.api_key)
        )
        return
    for ids in _profile_pages(client):
        yield [{"id": key} for key in ids]


def _profile_pages(client: RESTClient, order: str | None = None) -> Iterator[list[str]]:
    params = {"fields[profile]": "created", "page[size]": "100"}
    if order:
        params["sort"] = order
    for doc in documents(client, PROFILES.path, params):
        ids: list[str] = []
        for item in records(doc):
            identity = resource_object(item).get("id")
            if not isinstance(identity, str) or not identity.strip():
                raise ValueError("Missing Klaviyo profile ID")
            ids.append(identity)
        if not ids:
            if not order and not more_pages(doc):
                return
            # This snapshot removes profiles. Require manual review of
            # an unexpectedly empty page before making deletion decisions.
            raise ValueError("Empty Klaviyo profile ID page")
        yield ids


def _paired_profile_ids(
    first: RESTClient, last: RESTClient
) -> Iterator[list[dict[str, object]]]:
    """Read both ends of a single ID snapshot. Never publish either half.

    Klaviyo supports sort=id and sort=-id. On crossing, compare the entire
    overlap, including the last ID already emitted on each side. This also
    proves adjacency when the account has an exact multiple of two pages.
    """
    forward = _profile_pages(first, "id")
    backward = _profile_pages(last, "-id")
    low = high = None
    with ThreadPoolExecutor(2, thread_name_prefix="klaviyo_ids") as pool:
        while True:
            left = pool.submit(next, forward, None)
            right = pool.submit(next, backward, None)
            a, b = left.result(), right.result()
            if not a or not b:
                raise ValueError("Klaviyo profile scans ended without overlap")
            b.reverse()
            ascending = [low, *a] if low is not None else a
            descending = [*b, high] if high is not None else b
            for side in (ascending, descending):
                if any(x >= y for x, y in pairwise(side)):
                    raise ValueError("Klaviyo profile IDs out of order")
            if a[-1] < b[0]:
                low, high = a[-1], b[0]
                yield [{"id": x} for x in a + b]
                continue

            _check_overlap(ascending, descending)
            remaining = sorted(set(a + b))
            if low is not None and high is not None:
                remaining = [key for key in remaining if low < key < high]
            if remaining:
                yield [{"id": key} for key in remaining]
            return


def _check_overlap(ascending: list[str], descending: list[str]) -> None:
    begin = max(ascending[0], descending[0])
    end = min(ascending[-1], descending[-1])
    shared = [x for x in ascending if begin <= x <= end]
    if not shared or shared != [x for x in descending if begin <= x <= end]:
        raise ValueError("Klaviyo profile scans disagree at the boundary")
