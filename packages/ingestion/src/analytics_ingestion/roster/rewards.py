"""Reconcile Roster referral rewards by ID within the requested update window.

The endpoint can reorder rewards that share a timestamp. Keep both update
bounds fixed, merge identical IDs and check the distinct count before dlt
sees any rows. Creation dates don't reliably partition this endpoint.
"""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from math import ceil
from typing import cast

from analytics_ingestion.kit.parse import json_object

REPAIR_PAGE_SIZE = 100
type Reward = dict[str, object]
type Fetch = Callable[[dict[str, str | int]], object]


def iso(value: datetime) -> str:
    """Roster filter timestamps use UTC milliseconds."""
    return (
        value.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    )


def _stamp(value: object) -> datetime:
    if isinstance(value, str):
        try:
            stamp = datetime.fromisoformat(value)
            if stamp.tzinfo is not None:
                return stamp
        except ValueError:
            pass
    raise ValueError("Roster reward timestamp is missing or invalid")


class _CountChanged(ValueError):
    """A different set of rewards now falls inside the same update window."""


class RosterRewardShortfall(ValueError):
    """The distinct reward count was still short after the bounded repair."""


def _page(
    payload: object, page: int, size: int, expected: int | None
) -> tuple[list[Reward], int]:
    body = json_object(payload) or {}
    result = json_object(body.get("result")) or {}
    meta = json_object(result.get("pagination")) or {}
    total = meta.get("totalRecords")
    rows = result.get("data")
    if (
        body.get("success") is not True
        or type(total) is not int
        or total < 0
        or any(
            type(meta.get(k)) is not int
            for k in ("pageIndex", "pageSize", "totalPages")
        )
        or meta["pageIndex"] != page
        or meta["pageSize"] != size
        or not (
            meta["totalPages"] == ceil(total / size)
            or total == 0
            and meta["totalPages"] == 1
        )
        or not isinstance(rows, list)
        or not all(isinstance(r, dict) for r in cast(list[object], rows))
    ):
        raise ValueError("Roster reward page does not match its reported count")
    if expected is not None and expected != total:
        # A shrinking result can even make the last requested page disappear.
        raise _CountChanged("Roster reward count changed while paging")
    rows = cast(list[Reward], rows)
    if len(rows) != min(size, total - (page - 1) * size):
        raise ValueError("Roster reward page does not match its reported count")
    return rows, total


def _repair_pages(total: int, overlaps: list[int]) -> Iterator[tuple[int, int]]:
    """Read across repeated page boundaries first, within one 100-row pass."""
    # Pages of 250 and 100 can both lose the same row at 500, 1000, etc.
    # Position that boundary as close to the middle of a page as possible.
    remaining = set(range(1, ceil(total / REPAIR_PAGE_SIZE) + 1))
    for boundary in overlaps:
        width = max(
            range(REPAIR_PAGE_SIZE, 250),
            key=lambda w: min(boundary % w, w - boundary % w),
        )
        offset = boundary // width * width
        first = ceil(offset / REPAIR_PAGE_SIZE) + 1
        last = (offset + width) // REPAIR_PAGE_SIZE
        # Only replace whole pages. These ranks help choose requests, never
        # establish completeness. Only the distinct ID count can do that.
        replaced = remaining.intersection(range(first, last + 1))
        if replaced:
            remaining.difference_update(replaced)
            yield width, offset // width + 1
    for index in sorted(remaining):
        yield REPAIR_PAGE_SIZE, index


def _identity(item: Reward, start: datetime, end: datetime) -> int:
    key = item.get("referralRewardId")
    # Roster can stamp creation a few milliseconds after an update.
    _stamp(item.get("createdAt"))
    updated = _stamp(item.get("updatedAt"))
    if type(key) is not int or key <= 0 or not start <= updated <= end:
        raise ValueError("Roster reward key or time range could not be verified")
    return key


def _collect(
    fetch: Fetch, start: datetime, end: datetime, size: int
) -> dict[int, Reward]:
    window = {"updatedAtMin": iso(start), "updatedAtMax": iso(end)}
    # The filter takes whole milliseconds, so check rewards against the same bound.
    start = start.replace(microsecond=start.microsecond // 1000 * 1000)
    accepted: dict[int, Reward] = {}

    def read(index: int, width: int, expected: int | None) -> tuple[int, set[int]]:
        params = dict(window, pageSize=width, pageIndex=index)
        rows, total = _page(fetch(params), index, width, expected)
        keys: set[int] = set()
        for item in rows:
            key = _identity(item, start, end)
            if key in accepted and accepted[key] != item:
                raise ValueError("Conflicting Roster reward across pages")
            accepted[key] = item
            keys.add(key)
        if len(accepted) > total:
            raise ValueError("More distinct Roster rewards than reported")
        return total, keys

    total, previous = read(1, size, None)
    overlaps: list[int] = []
    for index in range(2, ceil(total / size) + 1):
        _, current = read(index, size, total)
        if previous & current:
            overlaps.append((index - 1) * size)
        previous = current
    if len(accepted) == total:
        return accepted
    first_count = len(accepted)
    for width, index in _repair_pages(total, overlaps):
        read(index, width, total)
        if len(accepted) == total:
            return accepted
    raise RosterRewardShortfall(
        "Roster reward keys cannot be reconciled to the reported count "
        f"(expected {total}, first pass {first_count}, after repair {len(accepted)})"
    )


def reward_records(
    fetch: Fetch, start: datetime, end: datetime, size: int
) -> Iterator[Reward]:
    """Restart once from scratch if the vendor total moves. Never mix snapshots."""
    if (
        type(size) is not int
        or not 0 < size <= 250
        or start.tzinfo is None
        or end.tzinfo is None
        or start >= end
    ):
        raise ValueError("Invalid Roster reward limits")
    for attempt in range(2):
        try:
            records = _collect(fetch, start, end, size)
        except _CountChanged:
            if attempt:
                raise
        else:
            yield from records.values()
            return
