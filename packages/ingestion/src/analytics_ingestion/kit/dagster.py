"""Dagster pieces the sources share.

``manual_capture`` gives a kit source one serialized job. The job exists only
when client.yaml lists the source and its settings file (and, remotely, the
warehouse credential file) is readable (``require_files``). A source that
passes a ``schedule`` from client.yaml also gets one schedule for the job,
named like Shopify's ``<job without _load>_refresh_schedule``, on
``schedule.refresh`` or the source's default cron, in the client's reporting
time zone and stopped at first. Without one, the job runs only by hand.

``build_schedules`` gives a source with a load job its schedules (ADR 0024). A
``schedule`` block for the source in client.yaml adds them, all stopped at
first:

* refresh, on the toolkit cron unless ``schedule.refresh`` overrides it. It
  resumes from the dlt cursor; the first run starts at ``schedule.start``. A
  tick skips while a load run is queued or running, since the next refresh
  resumes from the cursor anyway. Priority 10.
* one nightly load run, such as a lookback or a sweep. It queues rather than
  skips, since it runs once. Priority -5. A source whose frequent run is
  already a sweep has none (``refresh_kind``).
* reconciliation, for a source with a reconcile job. It also queues.
  Priority -5.

Every cadence follows the client's reporting time zone, the calendar dbt
uses. ``ScheduleSpec`` lists everything that differs between the sources.
"""

import os
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import dagster as dg

from analytics_ingestion.client import ClientConfig, ConfigError, Refresh, Schedule
from analytics_ingestion.kit.runtime import readable, settings_path, target

Metadata = dict[str, str | int | list[str]]
Run = Callable[[Mapping[str, str]], Metadata]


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
    default_cron: str | None = None,
) -> dg.Definitions:
    """``run`` receives the process environment and returns run metadata.
    A ``schedule`` needs the source's ``default_cron``."""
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
    if default_cron is None:
        raise ValueError(f"{source} needs a default cron to be scheduled")
    try:
        timer = dg.ScheduleDefinition(
            name=f"{job.removesuffix('_load')}_refresh_schedule",
            job=capture,
            cron_schedule=schedule.refresh or default_cron,
            execution_timezone=config.reporting_time_zone,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )
    except dg.DagsterInvalidDefinitionError as error:
        raise ValueError(
            f"Invalid schedule in client.yaml sources.{source}.schedule.refresh: "
            f"{error}"
        ) from None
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
    without a reconcile job, or a nightly cron, has no such schedule. A
    source whose frequent run is not a refresh names its kind in
    ``refresh_kind``; the schedule is named after that kind."""

    # The source's name in client.yaml.
    source: str
    job: str
    op: str
    reconcile_job: str | None
    # The toolkit default; ``Schedule.refresh`` overrides it.
    refresh_cron: str
    nightly_kind: str
    nightly_cron: str | None
    nightly_window: timedelta | None
    reconcile_cron: str | None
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
    try:
        refresh_schedule = dg.ScheduleDefinition(
            name=f"{prefix}_{spec.refresh_kind}_schedule",
            job_name=spec.job,
            cron_schedule=schedule.refresh or spec.refresh_cron,
            execution_timezone=time_zone,
            execution_fn=refresh,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )
    except dg.DagsterInvalidDefinitionError as error:
        raise ConfigError(
            f"Invalid refresh schedule in client.yaml "
            f"sources.{spec.source}.schedule.refresh: {error}"
        ) from None
    schedules = [refresh_schedule]
    if spec.nightly_cron is not None:
        schedules.append(
            dg.ScheduleDefinition(
                name=f"{prefix}_{spec.nightly_kind}_schedule",
                job_name=spec.job,
                cron_schedule=spec.nightly_cron,
                execution_timezone=time_zone,
                execution_fn=nightly,
                default_status=dg.DefaultScheduleStatus.STOPPED,
            )
        )
    reconcile_job, reconcile_cron = spec.reconcile_job, spec.reconcile_cron
    if reconcile_job is not None and reconcile_cron is not None:

        def reconcile(context: dg.ScheduleEvaluationContext) -> dg.RunRequest:
            return dg.RunRequest(
                run_key=f"{reconcile_job}:{_tick(context).isoformat()}",
                tags=BACKGROUND_PRIORITY,
            )

        schedules.append(
            dg.ScheduleDefinition(
                name=f"{reconcile_job}_schedule",
                job_name=reconcile_job,
                cron_schedule=reconcile_cron,
                execution_timezone=time_zone,
                execution_fn=reconcile,
                default_status=dg.DefaultScheduleStatus.STOPPED,
            )
        )
    return schedules


def _tick(context: dg.ScheduleEvaluationContext) -> datetime:
    tick = context.scheduled_execution_time or datetime.now(UTC)
    return tick.astimezone(UTC).replace(microsecond=0)
