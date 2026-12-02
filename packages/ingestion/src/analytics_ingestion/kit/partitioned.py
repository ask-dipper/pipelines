"""The reference Dagster consumer of a windowed source (ADR 0058).

Built only on a source's public interface, ``kit.windowed``: its manifest
and ``load``. Another orchestrator could call the same ``load``; nothing in
a source knows this module exists.

* **One asset per table**, ``raw/<source>/<table>``
  (``raw/<source>/<connection>/<table>`` for one of several connections), in
  two subsettable multi-assets, one for windowed tables and one for snapshot
  tables, and one job for both: choosing tables is choosing assets, in a
  run, a job or a backfill.
* **Partitions.** Windowed tables are partitioned daily, in the client's
  reporting time zone, from the client's first day. Today is a partition
  too, read up to the moment the run starts. A run of a range of days reads
  them as one window.
* **History.** A backfill of days runs up to ``DAYS_PER_RUN`` of them per
  run, each run's range read as one window.
* **Plain runs.** A run with no days, such as one started by hand without a
  schedule, catches up: it reads the snapshot tables, and the windowed
  tables as one window from ``rerun_days`` before the last day every
  selected table loaded through the run's start, and records each of those
  days as loaded. A load whose tables have never loaded a day, or are more
  than ``DAYS_PER_RUN`` days behind, refuses before reading anything and
  points to a history load, which reads the days in runs that fit the max
  runtime.
* **Snapshots.** A snapshot table is unpartitioned: every run that includes
  it reads it in full, so a refresh of days also refreshes the snapshots. It
  runs on its own without days.
* **Late data.** Each scheduled run reads the current partition and the
  ``rerun_days`` before it; merge makes the rereads harmless.
* **Incremental refresh.** With ``incremental``, for a source whose windowed
  tables are filtered on a change time, the first scheduled run of a day
  reads as above, with every daily snapshot table. Every later one reads
  only the windowed tables, from ``OVERLAP`` before the end of today's last
  read (``READ_FROM``), so a tick reads only what changed since the last.
* **Retries.** A failed window or snapshot is retried in place; a run
  cancelled or stopped at its max runtime is not, nor a plain run that
  refuses.
* **One step at a time.** The windowed and snapshot steps write one dlt
  pipeline, so a run takes them in turn (``kit.dagster.load_job``).
* **Schedule.** One, at the ``schedule.refresh`` cadence in client.yaml,
  stopped at first, skipping while a run of the job is active. Snapshot
  tables too slow to read every day, such as Klaviyo's segment membership,
  are ``weekly``: the refresh leaves them out, and a second schedule,
  ``<job without _load>_weekly_schedule``, reads only them early on Sunday,
  with up to ``WEEKLY_MAX_RUNTIME``. It queues behind a running load rather
  than skip, since it runs once a week. Windowed tables whose late data
  outlasts ``rerun_days``, such as Northbeam's long attribution windows,
  have ``weekly_rereads``: the refresh reads them as usual, and the weekly
  run reads them again over the days given before the current one.
* **Evidence.** Rows on each table's materialization, and source coverage
  (``kit.coverage``) only when every table is complete through the claim, so
  a gap, in time or in tables, is never claimed as complete. A windowed run
  claims its window's end once every windowed table has every partition
  through it, held back to each daily snapshot table's last read; a
  snapshot run of a source with no windowed tables claims its read's start,
  held back the same way. A weekly table never holds a claim back; its own
  materialization says how old it is. A snapshot that ``prunes`` a windowed
  table only removes its deleted rows, so it does not hold the claim back
  either.
"""

import os
import re
from bisect import bisect_right
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config.run_tags import API_BUDGET

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import (
    STARTABLE,
    dataset_tag,
    job_tags,
    load_job,
    require_files,
)
from analytics_ingestion.kit.incremental import READ_FROM
from analytics_ingestion.kit.partitioned_schedules import (
    RANGE_END,
    RANGE_START,
    refresh_schedule,
    table_refresh_schedule,
    weekly_schedule,
)
from analytics_ingestion.kit.plan import (
    DAYS_PER_RUN,
    Plan,
    snapshot_keys,
    table_keys,
    windowed_keys,
)
from analytics_ingestion.kit.runtime import target_name
from analytics_ingestion.kit.windowed import Metadata, Table, WindowedSource, load

# A failed window or snapshot reads the same again, so retrying it is safe.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
RETRY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)
# The run tag of a run of one day.
PARTITION = "dagster/partition"


def slug(source: WindowedSource) -> str:
    """The source's name as Dagster names an op: ``bigquery_goodday`` for
    connection ``bigquery.goodday``."""
    return source.name.replace(".", "_")


def require_source_files(
    env: Mapping[str, str], source: WindowedSource, settings: str | None = None
) -> None:
    """Fail definition load without the source's settings file and target
    credentials: ``<settings or source>.json``, or
    ``<connector>_<connection>.json`` and the connection's own target for one
    of several connections (ADR 0069)."""
    listed, _, connection = source.name.partition(".")
    if connection:
        connector = settings or listed
        require_files(
            env, target_name(source.name), settings=f"{connector}_{connection}"
        )
    else:
        require_files(env, source.name, settings=settings)


def partitioned_capture(
    config: ClientConfig, env: Mapping[str, str], source: WindowedSource, plan: Plan
) -> dg.Definitions:
    """The source's table assets, its startable job and, with a schedule,
    its refresh schedule. Nothing unless client.yaml lists the source."""
    if not config.enabled(source.name):
        return dg.Definitions()
    require_source_files(env, source, plan.settings)
    if plan.weekly - snapshot_keys(source).keys():
        raise ValueError(f"{source.name}: only snapshot tables can be weekly")
    if plan.weekly_rereads.keys() - windowed_keys(source).keys():
        raise ValueError(f"{source.name}: only windowed tables can be reread weekly")
    zone = config.reporting_time_zone
    days = None
    assets: list[dg.AssetsDefinition] = []
    if any(table.windowed for table in source.tables):
        if plan.first_day is None:
            raise ValueError(f"{source.name} has windowed tables but no first day")
        daily = dg.DailyPartitionsDefinition(
            start_date=plan.first_day.isoformat(), timezone=zone, end_offset=1
        )
        days = Days(daily, plan.rerun_days, windowed_keys(source), plan.days_per_run)
        assets.append(windowed_assets(source, days, plan.weekly))
    if snapshot_keys(source):
        first = EPOCH
        if plan.first_day is not None:
            first = datetime.combine(plan.first_day, time(), ZoneInfo(zone))
        assets.append(snapshot_assets(source, first.astimezone(UTC), plan.weekly, days))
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
        **({API_BUDGET: plan.api_budget} if plan.api_budget is not None else {}),
    }
    if plan.table_schedules is not None:
        return _table_definitions(source, assets, tags, plan, zone)
    about = f"Load {source.name}: every table, or the table assets selected."
    capture = load_job(plan.job.name, assets, tags, about)
    if plan.schedule is None:
        return dg.Definitions(assets=assets, jobs=[capture])
    daily = None if days is None else days.daily
    timers = [refresh_schedule(source, plan, daily, zone)]
    if plan.weekly or plan.weekly_rereads:
        timers.append(weekly_schedule(source, plan, daily, zone))
    return dg.Definitions(assets=assets, jobs=[capture], schedules=timers)


def _table_definitions(
    source: WindowedSource,
    assets: list[dg.AssetsDefinition],
    tags: dict[str, str],
    plan: Plan,
    zone: str,
) -> dg.Definitions:
    """One startable job and optional refresh schedule per table of ``source``."""
    assert plan.table_schedules is not None
    keys = table_keys(source)
    prefix = plan.job.name.removesuffix("_load")
    jobs = []
    timers: list[dg.ScheduleDefinition] = []
    for table in source.tables:
        job_name = f"{prefix}_{table.name}_load"
        about = f"Load {source.name}.{table.name}."
        jobs.append(
            dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job builder returns partially unknown types.
                name=job_name,
                selection=dg.AssetSelection.assets(keys[table.name]),
                description=about,
                tags={**tags, **STARTABLE},
                executor_def=dg.in_process_executor,
            )
        )
        if (cadence := plan.table_schedules.get(table.name)) is not None:
            timers.append(
                table_refresh_schedule(source, job_name, table.name, cadence, zone)
            )
    return dg.Definitions(assets=assets, jobs=jobs, schedules=timers)


@dataclass(frozen=True)
class Days:
    """A source's daily partitions, the days each plain run reads again,
    its windowed tables, and the most days one backfill or catch-up run takes."""

    daily: dg.DailyPartitionsDefinition
    rerun_days: int
    windowed: Mapping[str, dg.AssetKey]
    days_per_run: int = DAYS_PER_RUN


def windowed_assets(
    source: WindowedSource, days: Days, weekly: frozenset[str] = frozenset()
) -> dg.AssetsDefinition:
    """``<source>_raw``: the windowed tables, one daily partition each."""
    keys = days.windowed
    # Snapshots that hold the claim back: a pruning one only deletes rows.
    snapshots = [
        key
        for name, key in snapshot_keys(source, weekly).items()
        if source.table(name).prunes is None
    ]

    @dg.multi_asset(
        name=f"{slug(source)}_raw",
        specs=[spec(source.table(name), key, days.daily) for name, key in keys.items()],
        can_subset=True,
        retry_policy=RETRY,
        backfill_policy=dg.BackfillPolicy.multi_run(days.days_per_run),
    )
    def materialize(
        context: dg.AssetExecutionContext,
    ) -> Iterator[dg.MaterializeResult[None]]:
        started = datetime.now(UTC).replace(microsecond=0)
        selected = context.selected_asset_keys
        chosen = {name: key for name, key in keys.items() if key in selected}
        plain = not has_days(context.run.tags)
        if plain:
            span = catch_up_or_refuse(context, days, chosen.values(), started)
            window = catch_up_window(days.daily, span, started)
        else:
            span = (context.partition_key_range.start, context.partition_key_range.end)
            window = run_window(context, started)
        metadata = stoppable_load(source, window, list(chosen))
        claim = held_back(context.instance, snapshots, window[1])
        loading = {key: key in selected for key in keys.values()}
        if claim is not None and gap_free(context.instance, days.daily, span, loading):
            coverage.publish(source.pipeline(os.environ), source.name, claim)
        if plain:
            log_days(context, chosen, days.daily, (span, metadata))
        else:
            yield from results(keys, chosen, metadata)

    return materialize


def run_window(
    context: dg.AssetExecutionContext, started: datetime
) -> tuple[datetime, datetime]:
    """What a run of days reads: its days up to its start, from ``READ_FROM``
    on when an incremental refresh names it."""
    partitions = context.partition_time_window
    start = partitions.start.astimezone(UTC)
    if (resumed := context.run.tags.get(READ_FROM)) is not None:
        start = max(start, datetime.fromisoformat(resumed))
    return start, min(partitions.end.astimezone(UTC), started)


def catch_up_window(
    daily: dg.DailyPartitionsDefinition, span: tuple[str, str], started: datetime
) -> tuple[datetime, datetime]:
    """What a plain run reads: whole days from ``span``'s first to its start."""
    first = daily.time_window_for_partition_key(span[0]).start
    end = min(daily.time_window_for_partition_key(span[1]).end, started)
    return first.astimezone(UTC), end.astimezone(UTC)


def snapshot_assets(
    source: WindowedSource,
    first: datetime,
    weekly: frozenset[str] = frozenset(),
    days: Days | None = None,
) -> dg.AssetsDefinition:
    """``<source>_snapshot``: the snapshot tables, unpartitioned, each read in
    full from ``first``, the client's first day, to the run's start. With
    ``days``, a plain run that also selects windowed tables refuses as their
    step does when they need a history load."""
    keys = snapshot_keys(source)
    daily = snapshot_keys(source, weekly)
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
        if days is not None and not has_days(context.run.tags):
            loaded = selected_windowed(context.run, days.windowed.values())
            if loaded:
                _ = catch_up_or_refuse(context, days, loaded, started)
        selected = context.selected_asset_keys
        chosen = [name for name, key in keys.items() if key in selected]
        metadata = stoppable_load(source, (first, started), chosen)
        others = [key for key in daily.values() if key not in selected]
        claim = held_back(context.instance, others, started)
        if only_snapshots and claim is not None:
            coverage.publish(source.pipeline(os.environ), source.name, claim)
        yield from results(keys, chosen, metadata)

    return materialize


def stoppable_load(
    source: WindowedSource, window: tuple[datetime, datetime], tables: list[str]
) -> Metadata:
    """``load``, failing for good when its run is cancelled or reaches its
    max runtime: under a retry policy Dagster would retry the interrupted
    step, restarting the read the run was stopped to end."""
    try:
        return load(source, os.environ, window, tables)
    except dg.DagsterExecutionInterruptedError as error:
        raise dg.Failure("The run was stopped.", allow_retries=False) from error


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
    instance: dg.DagsterInstance,
    daily: dg.DailyPartitionsDefinition,
    span: tuple[str, str],
    loading: Mapping[dg.AssetKey, bool],
) -> bool:
    """Whether every windowed table will have every partition through
    ``span``'s last day once this run lands: the tables it is ``loading``
    need every day before its first, the others every day through its last."""
    first, last = span
    days = daily.get_partition_keys()
    before = {day for day in days if day < first}
    through = {day for day in days if day <= last}
    return all(
        (before if loads else through) <= instance.get_materialized_partitions(key)
        for key, loads in loading.items()
    )


class NeedsHistory(Exception):
    """A plain run of days the load should read as a history load."""


def has_days(tags: Mapping[str, str]) -> bool:
    """Whether a run names its days: one partition, or a range of them."""
    return PARTITION in tags or (RANGE_START in tags and RANGE_END in tags)


def selected_windowed(
    run: dg.DagsterRun, windowed: Iterable[dg.AssetKey]
) -> list[dg.AssetKey]:
    """The windowed tables a run loads; every one when it names no assets,
    which Dagster records as None or as an empty selection."""
    chosen = run.asset_selection
    return [key for key in windowed if not chosen or key in chosen]


def catch_up(
    instance: dg.DagsterInstance,
    days: Days,
    keys: Iterable[dg.AssetKey],
    now: datetime,
) -> tuple[str, str]:
    """The first and last day a plain run reads: from ``rerun_days`` before
    the last day every table in ``keys`` has loaded, through today. Raises
    NeedsHistory when a table has never loaded a day, or more than
    ``DAYS_PER_RUN`` days after that last one are missing."""
    found = [instance.get_materialized_partitions(key) for key in keys]
    if not found or not all(found):
        raise NeedsHistory("has never loaded its days")
    last = min(max(partitions) for partitions in found)
    every = days.daily.get_partition_keys(current_time=now)
    missing = sum(1 for day in every if day > last)
    if missing > days.days_per_run:
        raise NeedsHistory(f"is {missing} days behind")
    first = max(0, bisect_right(every, last) - 1 - days.rerun_days)
    return every[first], every[-1]


def catch_up_or_refuse(
    context: dg.AssetExecutionContext,
    days: Days,
    keys: Iterable[dg.AssetKey],
    now: datetime,
) -> tuple[str, str]:
    """``catch_up``, failing for good, before reading anything, when the
    load needs a history load. Retrying would only refuse again."""
    try:
        return catch_up(context.instance, days, keys, now)
    except NeedsHistory as needs:
        message = (
            f"{context.run.job_name} {needs}. A run without days reads at most "
            f"{days.days_per_run} days, so start a history load from the first day "
            "it should have, then run the load again."
        )
        raise dg.Failure(message, allow_retries=False) from None


def log_days(
    context: dg.AssetExecutionContext,
    keys: Mapping[str, dg.AssetKey],
    daily: dg.DailyPartitionsDefinition,
    read: tuple[tuple[str, str], Metadata],
) -> None:
    """Record each day of a plain run's span as loaded, for each table, with
    the whole window's read; the rows, counted for the whole window, go on
    the last day."""
    (first, last), metadata = read
    every = daily.get_partition_keys_in_range(dg.PartitionKeyRange(first, last))
    for name, key in keys.items():
        for day in every:
            facts: dict[str, str | int | list[str]] = {
                "window_start": metadata["window_start"],
                "window_end": metadata["window_end"],
                "load_ids": metadata["load_ids"],
            }
            if day == last:
                facts["dagster/row_count"] = metadata[f"{name}_rows"]
            context.log_event(
                dg.AssetMaterialization(key, partition=day, metadata=facts)
            )
