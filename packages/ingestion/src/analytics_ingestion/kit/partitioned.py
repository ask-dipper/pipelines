"""One Dagster asset for any windowed source (ADR 0058).

A windowed source is a pure function of a window: given ``[start, end)`` it
returns dlt resources that read exactly the rows whose filter field (such as
``updated_at``) falls in it, and merge them on their primary key. It keeps no
cursor, lookback or catch-up of its own.

Everything about *which* window and *when* lives here, once:

* **Partitions.** Daily partitions from the source's first day, in the
  client's reporting time zone. Today is a partition too, read up to the
  moment the run starts, so a refresh sees today's rows.
* **Backfills.** Dagster's own: a backfill runs each day as its own run,
  and a run of a range of days (as the schedule starts) reads them as one
  window.
* **Late data.** Each scheduled run reads the current partition and the
  ``rerun_days`` before it; merge makes the rereads harmless.
* **Retries.** A failed window is retried in place; it reads the same window.
* **Schedule.** One, at the ``schedule.refresh`` cadence in client.yaml,
  stopped at first, skipping while a run of the job is active.
* **Evidence.** Rows per table as run metadata (``dagster/row_count`` sums
  them), and source coverage (``kit.coverage``) once every partition before
  the window has loaded, so a gap is never claimed as complete.

The write goes through ``kit.writes``, as every other load does.
"""

import os
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import dagster as dg
from analytics_client_config import Refresh
from analytics_client_config.run_tags import STARTABLE
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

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
    require_files,
    tick,
)
from analytics_ingestion.kit.writes import open_writes, row_counts

Read = Callable[
    [Mapping[str, str], datetime, datetime], DltSource | Iterable[DltResource]
]
RANGE_START = "dagster/asset_partition_range_start"
RANGE_END = "dagster/asset_partition_range_end"
# A failed window reads the same window again, so retrying it is safe.
RETRY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)


@dataclass(frozen=True)
class WindowedSource:
    """What a windowed source supplies; the rest is ``partitioned_capture``.

    ``name`` is its client.yaml listing and its coverage name. ``pipeline``
    opens the dlt pipeline it writes. ``read`` returns the resources for one
    window, both bounds UTC and ``end`` never after the run started."""

    name: str
    pipeline: Callable[[Mapping[str, str]], Pipeline]
    read: Read
    first_day: date
    # Days before the current one that each scheduled run reads again.
    rerun_days: int = 1


def partitions(source: WindowedSource, time_zone: str) -> dg.DailyPartitionsDefinition:
    """Daily partitions from ``first_day`` through today, in ``time_zone``."""
    return dg.DailyPartitionsDefinition(
        start_date=source.first_day.isoformat(),
        timezone=time_zone,
        end_offset=1,
    )


def partitioned_capture(
    config: ClientConfig,
    env: Mapping[str, str],
    source: WindowedSource,
    *,
    asset: str,
    job: Load,
    kinds: set[str],
    description: str,
    schedule: Refresh | None,
    max_runtime: timedelta = DEFAULT_MAX_RUNTIME,
) -> dg.Definitions:
    """The source's partitioned asset, its startable job and, with a
    ``schedule``, its refresh schedule. Nothing unless client.yaml lists it."""
    if not config.enabled(source.name):
        return dg.Definitions()
    require_files(env, source.name)
    daily = partitions(source, config.reporting_time_zone)

    @dg.asset(
        name=asset,
        key_prefix=["raw", source.name],
        group_name=source.name,
        kinds=kinds,
        description=description,
        partitions_def=daily,
        retry_policy=RETRY,
    )
    def materialize(context: dg.AssetExecutionContext) -> dg.MaterializeResult[None]:
        started = datetime.now(UTC).replace(microsecond=0)
        window = context.partition_time_window
        start = window.start.astimezone(UTC)
        end = min(window.end.astimezone(UTC), started)
        metadata = load(source, os.environ, start, end)
        first = context.partition_key_range.start
        if gap_free(
            daily,
            first,
            context.instance.get_materialized_partitions(context.asset_key),
        ):
            coverage.publish(source.pipeline(os.environ), source.name, end)
        return dg.MaterializeResult(value=None, metadata=metadata)

    tags = {
        **{
            name: value
            for name, value in job_tags(
                source.name.replace("_", "-"), max_runtime
            ).items()
            # Windows are idempotent, so Dagster may retry a failed one.
            if name != "dagster/retry_on_asset_or_op_failure"
        },
        **dataset_tag(job.dataset),
        **STARTABLE,
    }
    # The pinned Dagster factory's return type is partially untyped.
    capture = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=job.name,
        selection=[materialize],
        description=description,
        tags=tags,
    )
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    timer = refresh_schedule(
        job.name,
        daily,
        rerun_days=source.rerun_days,
        cadence=schedule,
        tags=cadence_tags(source.name),
        time_zone=config.reporting_time_zone,
    )
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])


def load(
    source: WindowedSource, env: Mapping[str, str], start: datetime, end: datetime
) -> dict[str, str | int | list[str]]:
    """Read and write ``[start, end)``; its run metadata."""
    if start >= end:
        raise ValueError(f"Window {start.isoformat()} .. {end.isoformat()} is empty")
    writes = open_writes(source.pipeline(env))
    info = writes.run(source.read(env, start, end))
    counts = {
        table: rows
        for table, rows in row_counts(writes.pipeline).items()
        if not table.startswith("_dlt")
    }
    return {
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        **{f"{table}_rows": rows for table, rows in sorted(counts.items())},
        "dagster/row_count": sum(counts.values()),
        "load_ids": list(info.loads_ids),
    }


def gap_free(
    daily: dg.DailyPartitionsDefinition, first: str, materialized: Iterable[str]
) -> bool:
    """Whether every partition before ``first`` has loaded."""
    done = set(materialized)
    return all(key in done for key in _before(daily, first))


def _before(daily: dg.DailyPartitionsDefinition, first: str) -> Iterator[str]:
    for key in daily.get_partition_keys():
        if key >= first:
            return
        yield key


def refresh_schedule(
    job: str,
    daily: dg.DailyPartitionsDefinition,
    *,
    rerun_days: int,
    cadence: Refresh,
    tags: Mapping[str, str],
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``: one run of the current
    partition and the ``rerun_days`` before it, stopped at first."""

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        now = tick(context)
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            yield dg.SkipReason("Before the source's first day")
            return
        first = keys[max(0, len(keys) - 1 - rerun_days)]
        yield dg.RunRequest(
            run_key=f"{job}:{now.isoformat()}",
            tags={RANGE_START: first, RANGE_END: keys[-1], **REFRESH_PRIORITY},
        )

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        cron_schedule=cron(cadence.refresh, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=dict(tags),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )
