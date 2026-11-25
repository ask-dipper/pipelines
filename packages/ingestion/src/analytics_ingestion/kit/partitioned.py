"""The reference Dagster consumer of a windowed source (ADR 0058).

Built only on a source's public interface, ``kit.windowed``: its manifest
and ``load``. Another orchestrator could call the same ``load``; nothing in
a source knows this module exists.

* **One asset per table**, ``raw/<source>/<table>``, in one subsettable
  multi-asset: choosing tables is choosing assets, in a run, a job or a
  backfill.
* **Partitions.** Daily, in the client's reporting time zone, from the
  client's first day. Today is a partition too, read up to the moment the
  run starts. A run of a range of days reads them as one window.
* **Late data.** Each scheduled run reads the current partition and the
  ``rerun_days`` before it; merge makes the rereads harmless.
* **Retries.** A failed window is retried in place.
* **Schedule.** One, at the ``schedule.refresh`` cadence in client.yaml,
  stopped at first, skipping while a run of the job is active.
* **Evidence.** Rows on each table's materialization, and source coverage
  (``kit.coverage``) only when every table has every partition through the
  window's end, so a gap, in time or in tables, is never claimed as complete.
"""

import os
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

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
from analytics_ingestion.kit.windowed import WindowedSource, load

RANGE_START = "dagster/asset_partition_range_start"
RANGE_END = "dagster/asset_partition_range_end"
# A failed window reads the same window again, so retrying it is safe.
RETRY = dg.RetryPolicy(max_retries=2, delay=30, backoff=dg.Backoff.EXPONENTIAL)


@dataclass(frozen=True)
class Plan:
    """How this client runs a source: its first day, its job and the
    client.yaml ``schedule``."""

    first_day: date
    job: Load
    schedule: Refresh | None
    # Days before the current one that each scheduled run reads again.
    rerun_days: int = 1
    max_runtime: timedelta = DEFAULT_MAX_RUNTIME


def table_keys(source: WindowedSource) -> dict[str, dg.AssetKey]:
    return {
        table.name: dg.AssetKey(["raw", source.name, table.name])
        for table in source.tables
    }


def partitioned_capture(
    config: ClientConfig, env: Mapping[str, str], source: WindowedSource, plan: Plan
) -> dg.Definitions:
    """The source's table assets, its startable job and, with a schedule,
    its refresh schedule. Nothing unless client.yaml lists the source."""
    if not config.enabled(source.name):
        return dg.Definitions()
    if not all(table.windowed for table in source.tables):
        raise ValueError(f"{source.name}: snapshot tables need their own asset")
    require_files(env, source.name)
    daily = dg.DailyPartitionsDefinition(
        start_date=plan.first_day.isoformat(),
        timezone=config.reporting_time_zone,
        end_offset=1,
    )
    keys = table_keys(source)

    @dg.multi_asset(
        name=f"{source.name}_raw",
        specs=[
            dg.AssetSpec(
                keys[table.name],
                description=table.description,
                group_name=source.name,
                kinds={"dlt"},
                partitions_def=daily,
                skippable=True,
            )
            for table in source.tables
        ],
        can_subset=True,
        retry_policy=RETRY,
    )
    def materialize(
        context: dg.AssetExecutionContext,
    ) -> Iterator[dg.MaterializeResult[None]]:
        started = datetime.now(UTC).replace(microsecond=0)
        window = context.partition_time_window
        start = window.start.astimezone(UTC)
        end = min(window.end.astimezone(UTC), started)
        chosen = [
            name for name, key in keys.items() if key in context.selected_asset_keys
        ]
        metadata = load(source, os.environ, (start, end), chosen)
        if gap_free(context, daily, keys.values()):
            coverage.publish(source.pipeline(os.environ), source.name, end)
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

    tags = {
        **{
            name: value
            for name, value in job_tags(
                source.name.replace("_", "-"), plan.max_runtime
            ).items()
            # Windows are idempotent, so Dagster may retry a failed one.
            if name != "dagster/retry_on_asset_or_op_failure"
        },
        **dataset_tag(plan.job.dataset),
    }
    about = f"Load {source.name}: every table, or the table assets selected."
    capture = load_job(plan.job.name, materialize, tags, about)
    if plan.schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    timer = refresh_schedule(source, plan, daily, config.reporting_time_zone)
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])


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
    daily: dg.DailyPartitionsDefinition,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``: one run of every table for
    the current partition and the ``rerun_days`` before it, stopped at first."""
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
        keys = daily.get_partition_keys(current_time=now)
        if not keys:
            yield dg.SkipReason("Before the source's first day")
            return
        first = keys[max(0, len(keys) - 1 - plan.rerun_days)]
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
        tags=cadence_tags(source.name),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )
