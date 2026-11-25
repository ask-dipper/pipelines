"""Where an incremental refresh reads on from (``kit.partitioned``).

A day's first scheduled run reads in full. Every later one reads only the
windowed tables, from ``OVERLAP`` before the end of today's last read, which
it names in the ``READ_FROM`` run tag.
"""

from collections.abc import Iterable
from datetime import datetime, timedelta

import dagster as dg

# A run tag: windowed tables read their partitions from this instant on.
READ_FROM = "analytics/read_from"
# How far before the last read's end an incremental refresh reads again, for
# changes the source indexed late.
OVERLAP = timedelta(minutes=5)


def read_on_from(
    instance: dg.DagsterInstance,
    snapshots: Iterable[dg.AssetKey],
    windowed: Iterable[dg.AssetKey],
    day: tuple[str, datetime],
) -> datetime | None:
    """Where an incremental refresh reads ``day`` (its partition key and
    start) from: ``OVERLAP`` before the earliest end of each ``windowed``
    table's last read of it. None, for the day's first full read, while a
    table has no read of it or one of the ``snapshots`` was last read before
    it began."""
    today, began = day
    for key in snapshots:
        found = last_read(instance, dg.AssetRecordsFilter(asset_key=key))
        if found is None or found < began:
            return None
    ends: list[datetime] = []
    for key in windowed:
        scope = dg.AssetRecordsFilter(asset_key=key, asset_partitions=[today])
        found = last_read(instance, scope)
        if found is None:
            return None
        ends.append(found)
    return max(began, min(ends) - OVERLAP)


def last_read(
    instance: dg.DagsterInstance, scope: dg.AssetRecordsFilter
) -> datetime | None:
    """The end of the window the latest materialization in ``scope`` read."""
    records = instance.fetch_materializations(scope, limit=1).records
    if not records:
        return None
    found = records[0].asset_materialization
    if found is None:
        return None
    return datetime.fromisoformat(str(found.metadata["window_end"].value))
