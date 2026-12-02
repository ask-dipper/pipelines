"""Where an incremental refresh reads on from (``kit.partitioned``).

A day's first scheduled run reads in full. Every later one reads only the
windowed tables, from ``OVERLAP`` before the end of today's last read, which
it names in the ``READ_FROM`` run tag.
"""

from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta

import dagster as dg

# A run tag: windowed tables read their partitions from this instant on.
READ_FROM = "analytics/read_from"
# How far before the last read's end an incremental refresh reads again, for
# changes the source indexed late.
OVERLAP = timedelta(minutes=5)
# SQLite caps bound variables at 999 per query; batch storage_id lookups below it.
_STORAGE_ID_CHUNK = 500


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


def latest_reads(
    instance: dg.DagsterInstance,
    key: dg.AssetKey,
    partitions: Iterable[str],
) -> dict[str, datetime]:
    """Latest ``window_end`` recorded for each materialized partition."""
    wanted = set(partitions)
    if not wanted:
        return {}
    storage_ids = list(
        instance.get_latest_storage_id_by_partition(
            key, dg.DagsterEventType.ASSET_MATERIALIZATION, partitions=wanted
        ).values()
    )
    reads: dict[str, datetime] = {}
    for at in range(0, len(storage_ids), _STORAGE_ID_CHUNK):
        batch = storage_ids[at : at + _STORAGE_ID_CHUNK]
        records = instance.fetch_materializations(
            dg.AssetRecordsFilter(asset_key=key, storage_ids=batch),
            limit=len(batch),
        ).records
        for rec in records:
            mat = rec.asset_materialization
            if (
                rec.partition_key is not None
                and mat is not None
                and "window_end" in mat.metadata
            ):
                reads[rec.partition_key] = datetime.fromisoformat(
                    str(mat.metadata["window_end"].value)
                )
    return reads


def complete_days(
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    key: dg.AssetKey,
    days: Iterable[str],
) -> set[str]:
    """The subset of ``days`` whose latest read reached that day's partition end."""
    return {
        day
        for day, read in latest_reads(instance, key, days).items()
        if read >= daily.time_window_for_partition_key(day).end.astimezone(UTC)
    }


def latest_claim(
    instance: dg.DagsterInstance, key: dg.AssetKey, day: str
) -> datetime | None:
    """Coverage ceiling on ``key``'s latest materialization of ``day``:
    ``coverage_end`` when present (``None`` if empty), else ``window_end``."""
    scope = dg.AssetRecordsFilter(asset_key=key, asset_partitions=[day])
    records = instance.fetch_materializations(scope, limit=1).records
    found = records[0].asset_materialization if records else None
    if found is None:
        return None
    if "coverage_end" in found.metadata:
        raw = str(found.metadata["coverage_end"].value)
        return None if not raw else datetime.fromisoformat(raw)
    if "window_end" not in found.metadata:
        return None
    return datetime.fromisoformat(str(found.metadata["window_end"].value))


def held_back_windowed(
    instance: dg.DagsterInstance,
    loading: Mapping[dg.AssetKey, bool],
    day: str,
    claim: datetime | None,
) -> datetime | None:
    """Cap ``claim`` at every unselected windowed table's latest read for ``day``."""
    if claim is None:
        return None
    for key, loads in loading.items():
        if loads:
            continue
        read = latest_claim(instance, key, day)
        if read is None:
            return None
        claim = min(claim, read)
    return claim
