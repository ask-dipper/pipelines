"""Dagster pieces the sources share.

``manual_capture`` gives a kit source one serialized job. The job exists only
when client.yaml lists the source and its settings file (and, remotely, the
warehouse credential file) is readable (``require_files``). A source that
passes a ``schedule`` from client.yaml also gets one schedule for the job,
named like Shopify's ``<job without _load>_refresh_schedule``, at the cadence
``schedule.refresh`` names, in the client's reporting time zone and stopped at
first. Without one, the job runs only by hand.

``build_schedules`` gives a source with a load job its schedules (ADR 0024). A
``schedule`` block for the source in client.yaml adds them, all stopped at
first:

* refresh, at the cadence ``schedule.refresh`` names. It resumes from the dlt
  cursor; the first run starts at ``schedule.start``. A tick skips while a
  load run is queued or running, since the next refresh resumes from the
  cursor anyway. Priority 10.
* one nightly load run, such as a lookback or a sweep. It queues rather than
  skips, since it runs once. Priority -5. A source whose frequent run is
  already a sweep has none (``refresh_kind``).
* reconciliation, daily or weekly, for a source with a reconcile job. It also
  queues. Priority -5.

The toolkit names no source's times (ADR 0040). client.yaml names the refresh
cadence, no faster than the source's lane, and ``cron`` turns a cadence into a
cron expression. Every cadence follows the client's reporting time zone, the
calendar dbt uses. ``ScheduleSpec`` lists everything that differs between the
sources.
"""

import os
import zlib
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

import dagster as dg

from analytics_ingestion.client import Cadence, ClientConfig, Refresh, Schedule
from analytics_ingestion.kit.runtime import readable, settings_path, target

Metadata = dict[str, str | int | list[str]]
Run = Callable[[Mapping[str, str]], Metadata]

# The hour, in the reporting time zone, of each kind of daily or weekly run.
# One toolkit-wide choice per kind: nightly loads come first, reconciliation
# follows them, and refreshes run once the sources have settled the day before.
NIGHTLY_HOUR = 1
RECONCILE_HOUR = 4
REFRESH_HOUR = 6
_STEP_MINUTES: Mapping[Cadence, int] = {"every_5_minutes": 5, "every_15_minutes": 15}


def cron(cadence: Cadence, name: str, hour: int = REFRESH_HOUR) -> str:
    """The cron expression of the schedule ``name`` at ``cadence``.

    The minute is a stable offset derived from the name, so schedules at one
    cadence do not all start together. Weekly runs fall on Sunday."""
    offset = zlib.crc32(name.encode())
    if cadence in _STEP_MINUTES:
        step = _STEP_MINUTES[cadence]
        return f"{offset % step}-59/{step} * * * *"
    minute = offset % 60
    if cadence == "hourly":
        return f"{minute} * * * *"
    return f"{minute} {hour} * * {'0' if cadence == 'weekly' else '*'}"


def manual_capture(
    config: ClientConfig,
    env: Mapping[str, str],
    *,
    source: str,
    asset: str,
    job: str,
    kinds: set[str],
    description: str,
    run: Run,
    local_only: bool = False,
    max_runtime_seconds: int = 3600,
    tags: Mapping[str, str] | None = None,
    schedule: Schedule | Refresh | None = None,
) -> dg.Definitions:
    """``run`` receives the process environment and returns run metadata."""
    if not config.enabled(source):
        return dg.Definitions()
    require_files(env, source, local_only=local_only)

    @dg.asset(
        name=asset,
        key_prefix=["raw", source],
        group_name=source,
        kinds=kinds,
        description=description,
    )
    def materialize() -> dg.MaterializeResult[None]:
        return dg.MaterializeResult(value=None, metadata=run(os.environ))

    # The pinned Dagster factory's return type is partially untyped.
    capture = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
        name=job,
        selection=[materialize],
        tags={
            "analytics/exclusive-resource": source.replace("_", "-"),
            "dagster/retry_on_asset_or_op_failure": "false",
            # Run monitoring stops a run that outlives its bounded reads and load.
            "dagster/max_runtime": str(max_runtime_seconds),
            **(tags or {}),
        },
    )
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    name = f"{job.removesuffix('_load')}_refresh_schedule"
    timer = dg.ScheduleDefinition(
        name=name,
        job=capture,
        cron_schedule=cron(schedule.refresh, name),
        execution_timezone=config.reporting_time_zone,
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])


def require_files(
    env: Mapping[str, str], source: str, *, local_only: bool = False
) -> None:
    """Fail definition load unless the source's settings file and, remotely,
    the warehouse credential file are readable."""
    files = [
        ("ANALYTICS_SOURCE_SECRETS_ROOT", settings_path(env, source)),
        *target(env, source, local_only=local_only).credential_files(),
    ]
    for name, path in files:
        if not readable(path):
            raise ValueError(f"{name}: {path} must be readable before activation")


ACTIVE = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
]
REFRESH_PRIORITY = {"dagster/priority": "10"}
BACKGROUND_PRIORITY = {"dagster/priority": "-5"}


def bound(value: str) -> datetime:
    """A run window bound: an ISO instant with an offset, in whole seconds."""
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("Run config bounds must include a UTC offset")
    if parsed.microsecond:
        raise ValueError("Run config bounds must use whole seconds")
    return parsed


@dataclass(frozen=True)
class ScheduleSpec:
    """What differs between the sources' schedules.

    Schedule names follow the jobs: ``<job without _load>_refresh_schedule``,
    ``<job without _load>_<nightly kind>_schedule`` and
    ``<reconcile job>_schedule``. A ``nightly_window`` of None starts the
    nightly run at the schedule start, which a sweep ignores. A source
    without ``nightly``, or without a reconcile job and its cadence, has no
    such schedule. A source whose frequent run is not a refresh names its
    kind in ``refresh_kind``; the schedule is named after that kind."""

    # The source's name in client.yaml.
    source: str
    job: str
    op: str
    reconcile_job: str | None
    nightly_kind: str
    nightly: bool
    nightly_window: timedelta | None
    reconcile: Literal["daily", "weekly"] | None
    refresh_kind: str = "refresh"


def build_schedules(
    spec: ScheduleSpec,
    schedule: Schedule | None,
    time_zone: str,
    config: Mapping[str, object] | None = None,
) -> list[dg.ScheduleDefinition]:
    """The source's schedules in ``time_zone``, or none without a schedule.
    ``config`` adds run config every scheduled load carries."""
    if schedule is None:
        return []
    seed = schedule.start.isoformat()
    extra = dict(config or {})

    def load(kind: str, start: datetime | None, end: datetime) -> dg.RunRequest:
        run_config: dict[str, object] = {
            "kind": kind,
            "start": seed if start is None else start.isoformat(),
            "end": end.isoformat(),
            **extra,
        }
        return dg.RunRequest(
            run_key=f"{spec.job}:{kind}:{end.isoformat()}",
            run_config={"ops": {spec.op: {"config": run_config}}},
            tags=REFRESH_PRIORITY if kind == spec.refresh_kind else BACKGROUND_PRIORITY,
        )

    def refresh(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=spec.job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A dlt {spec.source} run is queued or running")
            return
        yield load(spec.refresh_kind, None, _tick(context))

    def nightly(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
        end = _tick(context)
        window = spec.nightly_window
        return load(spec.nightly_kind, None if window is None else end - window, end)

    prefix = spec.job.removesuffix("_load")
    name = f"{prefix}_{spec.refresh_kind}_schedule"
    schedules = [
        dg.ScheduleDefinition(
            name=name,
            job_name=spec.job,
            cron_schedule=cron(schedule.refresh, name),
            execution_timezone=time_zone,
            execution_fn=refresh,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )
    ]
    if spec.nightly:
        name = f"{prefix}_{spec.nightly_kind}_schedule"
        schedules.append(
            dg.ScheduleDefinition(
                name=name,
                job_name=spec.job,
                cron_schedule=cron("daily", name, NIGHTLY_HOUR),
                execution_timezone=time_zone,
                execution_fn=nightly,
                default_status=dg.DefaultScheduleStatus.STOPPED,
            )
        )
    reconcile_job, cadence = spec.reconcile_job, spec.reconcile
    if reconcile_job is not None and cadence is not None:

        def reconcile(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
            return dg.RunRequest(
                run_key=f"{reconcile_job}:{_tick(context).isoformat()}",
                tags=BACKGROUND_PRIORITY,
            )

        schedules.append(
            dg.ScheduleDefinition(
                name=f"{reconcile_job}_schedule",
                job_name=reconcile_job,
                cron_schedule=cron(
                    cadence, f"{reconcile_job}_schedule", RECONCILE_HOUR
                ),
                execution_timezone=time_zone,
                execution_fn=reconcile,
                default_status=dg.DefaultScheduleStatus.STOPPED,
            )
        )
    return schedules


def _tick(context: dg.ScheduleEvaluationContext) -> datetime:
    tick = context.scheduled_execution_time or datetime.now(UTC)
    return tick.astimezone(UTC).replace(microsecond=0)
