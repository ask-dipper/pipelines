"""The reference Dagster consumer of a windowed source (ADR 0058).

Built only on a source's public interface, ``kit.windowed``: its manifest
and ``load``. Another orchestrator could call the same ``load``; nothing in
a source knows this module exists.

* **One asset per table**, ``raw/<source>/<table>``
  (``raw/bigquery/<connection>/<table>`` for one of several connections), in
  two subsettable multi-assets, one for windowed tables and one for snapshot
  tables, and one job for both: choosing tables is choosing assets, in a
  run, a job or a backfill.
* **Partitions.** Windowed tables are partitioned daily, in the client's
  reporting time zone, from the client's first day. Today is a partition
  too, read up to the moment the run starts. A run of a range of days reads
  them as one window.
* **Snapshots.** A snapshot table is unpartitioned: every run that includes
  it reads it in full, so a refresh of days also refreshes the snapshots. It
  runs on its own without days.
* **Late data.** Each scheduled run reads the current partition and the
  ``rerun_days`` before it; merge makes the rereads harmless.
* **Incremental refresh.** With ``incremental``, for a source whose windowed
  tables are filtered on a change time, the first scheduled run of a day
  reads as above, with every snapshot table. Every later one reads only the
  windowed tables, from ``OVERLAP`` before the end of today's last read
  (``READ_FROM``), so a tick reads only what changed since the last.
* **Retries.** A failed window or snapshot is retried in place.
* **One step at a time.** The windowed and snapshot steps write one dlt
  pipeline, so a run takes them in turn (``kit.dagster.load_job``).
* **Schedule.** One, at the ``schedule.refresh`` cadence in client.yaml,
  stopped at first, skipping while a run of the job is active.
* **Evidence.** Rows on each table's materialization, and source coverage
  (``kit.coverage``) only when every table is complete through the claim, so
  a gap, in time or in tables, is never claimed as complete. A windowed run
  claims its window's end once every windowed table has every partition
  through it, held back to each snapshot table's last read; a snapshot run
  of a source with no windowed tables claims its read's start, held back
  the same way. A snapshot that ``prunes`` a windowed table only removes its
  deleted rows, so it does not hold the claim back.
"""

import os
import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import Refresh

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import (
    ACTIVE,
    DEFAULT_MAX_RUNTIME,
    REFRESH_PRIORITY,
    Load,
    cadence_tags,
    cron,
    dataset_tag,
    job_tags,
    load_job,
    require_files,
    tick,
)
from analytics_ingestion.kit.windowed import Metadata, Table, WindowedSource, load

RANGE_START = "dagster/asset_partition_range_start"
RANGE_END = "dagster/asset_partition_range_end"
# A run tag: windowed tables read their partitions from this instant on.
READ_FROM = "analytics/read_from"
# How far before the last read's end an incremental refresh reads again, for
# changes the source indexed late.
OVERLAP = timedelta(minutes=5)
# A failed window or snapshot reads the same again, so retrying it is safe.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
RETRY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)


@dataclass(frozen=True)
class Plan:
    """How this client runs a source: its first day, its job and the
    client.yaml ``schedule``. A source of snapshot tables only has no first
    day; its reads start at the Unix epoch."""

    first_day: date | None
    job: Load
    schedule: Refresh | None
    # Days before the current one that each scheduled run reads again.
    rerun_days: int = 1
    max_runtime: timedelta = DEFAULT_MAX_RUNTIME
    # The settings file's name, when it is not the source's, such as
    # ``shopify`` for every Shopify source.
    settings: str | None = None
    # Whether scheduled runs after a day's first read on from the last one.
    incremental: bool = False


def table_keys(
    source: WindowedSource, tables: Iterable[Table] | None = None
) -> dict[str, dg.AssetKey]:
    """Each table's asset key, for ``tables`` or all of the source's."""
    return {
        table.name: dg.AssetKey(["raw", *source.name.split("."), table.name])
        for table in (source.tables if tables is None else tables)
    }


def slug(source: WindowedSource) -> str:
    """The source's name as Dagster names an op: ``bigquery_goodday`` for
    connection ``bigquery.goodday``."""
    return source.name.replace(".", "_")


def require_source_files(
    env: Mapping[str, str], source: WindowedSource, settings: str | None = None
) -> None:
    """Fail definition load without the source's settings file and target
    credentials: ``<settings or source>.json``, or ``<source>_<connection>.json``
    and the connection's own target for one of several connections."""
    listed, _, connection = source.name.partition(".")
    if connection:
        require_files(env, connection, settings=f"{listed}_{connection}")
    else:
        require_files(env, source.name, settings=settings)


def snapshot_keys(source: WindowedSource) -> dict[str, dg.AssetKey]:
    return table_keys(source, (t for t in source.tables if not t.windowed))


def windowed_keys(source: WindowedSource) -> dict[str, dg.AssetKey]:
    return table_keys(source, (t for t in source.tables if t.windowed))


def partitioned_capture(
    config: ClientConfig, env: Mapping[str, str], source: WindowedSource, plan: Plan
) -> dg.Definitions:
    """The source's table assets, its startable job and, with a schedule,
    its refresh schedule. Nothing unless client.yaml lists the source."""
    if not config.enabled(source.name):
        return dg.Definitions()
    require_source_files(env, source, plan.settings)
    zone = config.reporting_time_zone
    daily = None
    assets: list[dg.AssetsDefinition] = []
    if any(table.windowed for table in source.tables):
        if plan.first_day is None:
            raise ValueError(f"{source.name} has windowed tables but no first day")
        daily = dg.DailyPartitionsDefinition(
            start_date=plan.first_day.isoformat(), timezone=zone, end_offset=1
        )
        assets.append(windowed_assets(source, daily))
    if snapshot_keys(source):
        first = EPOCH
        if plan.first_day is not None:
            first = datetime.combine(plan.first_day, time(), ZoneInfo(zone))
        assets.append(snapshot_assets(source, first.astimezone(UTC)))
    tags = {
        **{
            name: value
            for name, value in job_tags(
                re.sub(r"[._]", "-", source.name), plan.max_runtime
            ).items()
            # Windows and snapshots are idempotent, so Dagster may retry them.
            if name != "dagster/retry_on_asset_or_op_failure"
        },
        **dataset_tag(plan.job.dataset),
    }
    about = f"Load {source.name}: every table, or the table assets selected."
    capture = load_job(plan.job.name, assets, tags, about)
    if plan.schedule is None:
        return dg.Definitions(assets=assets, jobs=[capture])
    timer = refresh_schedule(source, plan, daily, zone)
    return dg.Definitions(assets=assets, jobs=[capture], schedules=[timer])


def windowed_assets(
    source: WindowedSource, daily: dg.DailyPartitionsDefinition
) -> dg.AssetsDefinition:
    """``<source>_raw``: the windowed tables, one daily partition each."""
    keys = windowed_keys(source)
    # Snapshots that hold the claim back: a pruning one only deletes rows.
    snapshots = table_keys(
        source, (t for t in source.tables if not t.windowed and t.prunes is None)
    ).values()

    @dg.multi_asset(
        name=f"{slug(source)}_raw",
        specs=[spec(source.table(name), key, daily) for name, key in keys.items()],
        can_subset=True,
        retry_policy=RETRY,
    )
    def materialize(
        context: dg.AssetExecutionContext,
    ) -> Iterator[dg.MaterializeResult[None]]:
        started = datetime.now(UTC).replace(microsecond=0)
        window = context.partition_time_window
        start = window.start.astimezone(UTC)
        if (resumed := context.run.tags.get(READ_FROM)) is not None:
            start = max(start, datetime.fromisoformat(resumed))
        end = min(window.end.astimezone(UTC), started)
        chosen = [
            name for name, key in keys.items() if key in context.selected_asset_keys
        ]
        metadata = load(source, os.environ, (start, end), chosen)
        claim = held_back(context.instance, snapshots, end)
        if claim is not None and gap_free(context, daily, keys.values()):
            coverage.publish(source.pipeline(os.environ), source.name, claim)
        yield from results(keys, chosen, metadata)

    return materialize


def snapshot_assets(source: WindowedSource, first: datetime) -> dg.AssetsDefinition:
    """``<source>_snapshot``: the snapshot tables, unpartitioned, each read in
    full from ``first``, the client's first day, to the run's start."""
    keys = snapshot_keys(source)
    only_snapshots = len(keys) == len(source.tables)

    @dg.multi_asset(
        name=f"{slug(source)}_snapshot",
        specs=[spec(source.table(name), key) for name, key in keys.items()],
        can_subset=True,
        retry_policy=RETRY,
    )
    def materialize(
        context: dg.AssetExecutionContext,
    ) -> Iterator[dg.MaterializeResult[None]]:
        started = datetime.now(UTC).replace(microsecond=0)
        selected = context.selected_asset_keys
        chosen = [name for name, key in keys.items() if key in selected]
        metadata = load(source, os.environ, (first, started), chosen)
        others = [key for key in keys.values() if key not in selected]
        claim = held_back(context.instance, others, started)
        if only_snapshots and claim is not None:
            coverage.publish(source.pipeline(os.environ), source.name, claim)
        yield from results(keys, chosen, metadata)

    return materialize


def spec(
    table: Table, key: dg.AssetKey, daily: dg.DailyPartitionsDefinition | None = None
) -> dg.AssetSpec:
    return dg.AssetSpec(
        key,
        description=table.description,
        group_name=key.path[1],
        kinds={"dlt"},
        partitions_def=daily,
        skippable=True,
    )


def results(
    keys: Mapping[str, dg.AssetKey], chosen: Iterable[str], metadata: Metadata
) -> Iterator[dg.MaterializeResult[None]]:
    """One materialization per table loaded, with its rows and the load."""
    for name in chosen:
        yield dg.MaterializeResult(
            value=None,
            asset_key=keys[name],
            metadata={
                "window_start": metadata["window_start"],
                "window_end": metadata["window_end"],
                "dagster/row_count": metadata[f"{name}_rows"],
                "load_ids": metadata["load_ids"],
            },
        )


def held_back(
    instance: dg.DagsterInstance, snapshots: Iterable[dg.AssetKey], claim: datetime
) -> datetime | None:
    """``claim``, no later than the start of each snapshot table's last read;
    None while one has never been read."""
    for key in snapshots:
        event = instance.get_latest_materialization_event(key)
        found = None if event is None else event.asset_materialization
        if found is None:
            return None
        read = datetime.fromisoformat(str(found.metadata["window_end"].value))
        claim = min(claim, read)
    return claim


def gap_free(
    context: dg.AssetExecutionContext,
    daily: dg.DailyPartitionsDefinition,
    keys: Iterable[dg.AssetKey],
) -> bool:
    """Whether every table will have every partition through this run's last
    once it lands: the tables it loads need every day before its first, the
    others every day through its last."""
    span = context.partition_key_range
    days = daily.get_partition_keys()
    before = {day for day in days if day < span.start}
    through = {day for day in days if day <= span.end}
    return all(
        (before if key in context.selected_asset_keys else through)
        <= context.instance.get_materialized_partitions(key)
        for key in keys
    )


def refresh_schedule(
    source: WindowedSource,
    plan: Plan,
    daily: dg.DailyPartitionsDefinition | None,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``: one run of every table, for
    the current partition and the ``rerun_days`` before it when the source
    has windowed tables, stopped at first."""
    job = plan.job.name
    cadence = plan.schedule or Refresh("daily")

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        now = tick(context)
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        run_key = f"{job}:{now.isoformat()}"
        if daily is None:
            yield dg.RunRequest(run_key=run_key, tags=REFRESH_PRIORITY)
            return
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            yield dg.SkipReason("Before the source's first day")
            return
        today = keys[-1]
        since = None
        if plan.incremental:
            since = read_on_from(context.instance, source, daily, today)
        if since is not None:
            yield dg.RunRequest(
                run_key=run_key,
                asset_selection=list(windowed_keys(source).values()),
                tags={
                    RANGE_START: today,
                    RANGE_END: today,
                    READ_FROM: since.isoformat(),
                    **REFRESH_PRIORITY,
                },
            )
            return
        first = keys[max(0, len(keys) - 1 - plan.rerun_days)]
        yield dg.RunRequest(
            run_key=run_key,
            tags={RANGE_START: first, RANGE_END: keys[-1], **REFRESH_PRIORITY},
        )

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        cron_schedule=cron(cadence.refresh, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=cadence_tags(source.name),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def read_on_from(
    instance: dg.DagsterInstance,
    source: WindowedSource,
    daily: dg.DailyPartitionsDefinition,
    today: str,
) -> datetime | None:
    """Where an incremental refresh reads today from: ``OVERLAP`` before the
    earliest end of each windowed table's last read of ``today``. None, for
    the day's first full read, while a table has no read of today or a
    snapshot table was last read before today began."""
    began = daily.time_window_for_partition_key(today).start.astimezone(UTC)
    for key in snapshot_keys(source).values():
        found = last_read(instance, dg.AssetRecordsFilter(asset_key=key))
        if found is None or found < began:
            return None
    ends: list[datetime] = []
    for key in windowed_keys(source).values():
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
