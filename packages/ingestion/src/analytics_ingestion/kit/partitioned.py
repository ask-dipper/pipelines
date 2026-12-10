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
* **Late data.** A daily or weekly refresh reads today and ``rerun_days``
  before it (at least 7 days when weekly, so runs overlap); merge makes
  rereads harmless. A sub-daily refresh on windowed tables reads only those
  windowed tables for today (plus any incomplete or missed prior day) and
  pairs with ``<job without _load>_daily_audit_schedule`` to reload daily
  snapshots and reread ``rerun_days`` once a day (ADR 0077).
* **Recovery.** A refresh tick reads from the earliest day it still needs:
  an incomplete day in its look-back (``days_per_run``, ``rerun_days`` and a
  day, or a week, whichever is longest), or a day never read after a table's
  first loaded day, however old, or the day before it when that day's read
  stopped short (``plan.gap_start``). A run reads at most a set number of
  days besides its first: ``days_per_run`` for a sub-daily refresh, else
  ``rerun_days`` when that is more. When the span is longer, the tick asks
  for two runs: the windowed tables from that day for that many days, and
  its usual run, which still reads today. A long gap fills oldest first over
  several ticks, and coverage moves on with it. A look-back day read only in
  part goes first, since no later tick would find it: the usual run reads
  from it when it fits, else the other run does (``kit.recovery``). The
  daily audit reads the look-back's incomplete days, ``rerun_days`` and
  today. A plain run starts at the earliest needed day too, and refuses,
  naming it, when the span is too long for one run.
* **Incremental refresh.** With ``incremental``, for a source whose windowed
  tables are filtered on a change time, each sub-daily refresh reads from
  ``OVERLAP`` before the end of that day's last read (``READ_FROM``) when a
  partition has already materialized, starting at midnight for its first read
  and closing the prior day across midnight in one incremental pass.
* **Retries.** A failed window or snapshot is retried in place by its
  step's ``RETRY`` policy, and only there: the run is not relaunched after a
  step fails. A step that fails without retries (a cancelled run, a stop at
  its max runtime, a plain run that refuses) is not retried at all.
* **One step at a time.** The windowed and snapshot steps write one dlt
  pipeline, so a run takes them in turn (``kit.dagster.load_job``).
* **Schedule.** One refresh schedule at the ``schedule.refresh`` cadence in
  client.yaml, stopped at first, skipping while a run of the job is active.
  When faster than daily on windowed tables, it pairs with
  ``<job without _load>_daily_audit_schedule``. A declaration's ``reads``
  (``kit.reads``, ADR 0089) gives a table a slower run. A windowed table
  may wait for the daily audit. A table too slow to read every day, such as
  Klaviyo's segment membership or a snapshot that prunes, is weekly: only
  ``<job without _load>_weekly_audit_schedule`` reads it, early on Sunday
  with up to ``WEEKLY_MAX_RUNTIME``, a windowed one over its ``weekly_days``
  or from the last day it loaded. Both audit schedules queue behind running
  loads rather than skip; they start running and skip while the refresh
  schedule is off. A windowed table whose late data outlasts ``rerun_days``,
  such as Northbeam's, keeps the refresh and has ``weekly_days``: the weekly
  audit reads it again over those days before the current one.
* **Evidence.** Rows on each table's materialization, and source coverage
  (``kit.coverage``) only when every table is complete through the claim, so
  a gap, in time or in tables, is never claimed as complete. A windowed run
  claims its window's end once every windowed table has every partition
  through it, held back to each daily snapshot table's last read; a
  snapshot run of a source with no windowed tables claims its read's start,
  held back the same way. A windowed table left to the daily audit holds
  the claim back to its last read. A weekly table, snapshot or windowed,
  never holds a claim back; its own materialization says how old it is.
  A snapshot that ``prunes`` a windowed table only removes its deleted
  rows, so it does not hold the claim back either.
"""

import os
from collections.abc import Iterable, Iterator, Mapping
from datetime import UTC, datetime, time
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import raw_target_name
from analytics_client_config.run_tags import API_BUDGET

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.kit import coverage, incremental, windowed
from analytics_ingestion.kit.dagster import (
    dataset_tag,
    job_tags,
    load_job,
    require_files,
)
from analytics_ingestion.kit.migrations import PendingMigrationError
from analytics_ingestion.kit.partitioned_schedules import (
    RANGE_END,
    RANGE_START,
    TableJobContext,
    plan_schedules,
    table_definitions,
)
from analytics_ingestion.kit.plan import (
    Days,
    NeedsHistory,
    Plan,
    catch_up,
    snapshot_keys,
    windowed_keys,
)
from analytics_ingestion.kit.reads import check_slots
from analytics_ingestion.kit.runtime import resource_tag
from analytics_ingestion.kit.windowed import (
    Metadata,
    Table,
    WindowedSource,
    load,
    pipeline,
)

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
        require_files(
            env,
            raw_target_name(source.name),
            settings=f"{settings or listed}_{connection}",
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
    check_slots(source, plan.slots)
    zone = config.reporting_time_zone
    days = None
    assets: list[dg.AssetsDefinition] = []
    if any(table.windowed for table in source.tables):
        if plan.first_day is None:
            raise ValueError(f"{source.name} has windowed tables but no first day")
        daily = dg.DailyPartitionsDefinition(
            start_date=plan.first_day.isoformat(), timezone=zone, end_offset=1
        )
        keys = windowed_keys(source)
        slow = frozenset(key for name, key in keys.items() if name in plan.slots.weekly)
        days = Days(daily, plan.rerun_days, keys, plan.days_per_run, slow)
        assets.append(windowed_assets(source, days, plan.slots.weekly))
    if snapshot_keys(source):
        first = EPOCH
        if plan.first_day is not None:
            first = datetime.combine(plan.first_day, time(), ZoneInfo(zone))
        assets.append(
            snapshot_assets(source, first.astimezone(UTC), plan.slots.weekly, days)
        )
    tags = _source_tags(source, plan)
    if plan.table_schedules is not None:
        ctx = TableJobContext(tags, None if days is None else days.daily, zone)
        jobs, timers = table_definitions(source, plan, ctx)
        return dg.Definitions(assets=assets, jobs=jobs, schedules=timers or None)
    about = f"Load {source.name}: every table, or the table assets selected."
    capture = load_job(plan.job.name, assets, tags, about)
    timers = plan_schedules(source, plan, None if days is None else days.daily, zone)
    return dg.Definitions(assets=assets, jobs=[capture], schedules=timers or None)


def _source_tags(source: WindowedSource, plan: Plan) -> dict[str, str]:
    base = job_tags(resource_tag(source.name), plan.max_runtime)
    budget = {API_BUDGET: plan.api_budget} if plan.api_budget is not None else {}
    return {**base, **dataset_tag(plan.job.dataset), **budget}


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
        loading = {
            key: key in selected for key in keys.values() if key not in days.weekly
        }
        at = held_back(
            context.instance, snapshots, windowed.coverage_end(metadata, window[1])
        )
        claim = incremental.held_back_windowed(context.instance, loading, span[1], at)
        if claim is not None and gap_free(context.instance, days.daily, span, loading):
            coverage.publish(pipeline(source.name, os.environ), source.name, claim)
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
    if (resumed := context.run.tags.get(incremental.READ_FROM)) is not None:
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
            coverage.publish(pipeline(source.name, os.environ), source.name, claim)
        yield from results(keys, chosen, metadata)

    return materialize


def stoppable_load(
    source: WindowedSource, window: tuple[datetime, datetime], tables: list[str]
) -> Metadata:
    """``load``, failing for good when its run is cancelled or reaches its
    max runtime, or when a breaking schema migration is still pending."""
    try:
        return load(source, os.environ, window, tables)
    except PendingMigrationError as error:
        raise dg.Failure(str(error), allow_retries=False) from None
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
    facts = windowed.read_facts(metadata)
    for name in chosen:
        yield dg.MaterializeResult(
            value=None,
            asset_key=keys[name],
            metadata={**facts, "dagster/row_count": metadata[f"{name}_rows"]},
        )


def held_back(
    instance: dg.DagsterInstance,
    snapshots: Iterable[dg.AssetKey],
    claim: datetime | None,
) -> datetime | None:
    """``claim``, no later than the start of each snapshot table's last read;
    None while one has never been read."""
    if claim is None:
        return None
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
    """Whether every windowed table has all prior days completely read."""
    first, last = span
    days = daily.get_partition_keys()
    for key, loads in loading.items():
        need = {d for d in days if d < (first if loads else last)}
        if not need <= incremental.complete_days(instance, daily, key, need):
            return False
        if not loads and last not in incremental.latest_reads(instance, key, (last,)):
            return False
    return True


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
            facts = windowed.read_facts(metadata)
            if day == last:
                facts["dagster/row_count"] = metadata[f"{name}_rows"]
            context.log_event(
                dg.AssetMaterialization(key, partition=day, metadata=facts)
            )
