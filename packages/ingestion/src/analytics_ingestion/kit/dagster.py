"""Dagster pieces the sources share.

``manual_capture`` gives a kit source one serialized job. The job exists only
when client.yaml lists the source and its settings file (and, remotely, the
warehouse credential file) is readable (``require_files``). A source that
passes a ``schedule`` from client.yaml also gets one schedule for the job
(``refresh_schedule``), named like Shopify's
``<job without _load>_refresh_schedule``, on ``schedule.refresh`` or the
source's default cron (``DAILY_CRON`` unless it names another), in the
client's reporting time zone and stopped at first. A tick skips before
``schedule.start`` and while a run of the job is queued, running or
canceling. Without a schedule, the job runs only by hand.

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
from analytics_client_config import Refresh, Schedule

from analytics_ingestion.client import ClientConfig, ConfigError
from analytics_ingestion.kit.runtime import (
    SECRETS_ROOT_VARIABLE,
    readable,
    settings_path,
    target,
)

Metadata = dict[str, str | int | list[str]]
Run = Callable[[Mapping[str, str]], Metadata]

# Daily in the reporting time zone, after most sources settle the previous day.
DAILY_CRON = "0 6 * * *"
# Run monitoring stops a run that outlives its bounded reads and load.
DEFAULT_MAX_RUNTIME = timedelta(hours=1)
# Runs that share this tag's value never overlap; Dagster's run coordinator
# limits each value to one run.
EXCLUSIVE_RESOURCE = "analytics/exclusive-resource"


def job_tags(resource: str, max_runtime: timedelta | None) -> dict[str, str]:
    """Tags of a load job: serialized on ``resource``, never retried in place
    (the next run resumes from saved progress) and stopped after
    ``max_runtime``, unless that is None."""
    tags = {
        EXCLUSIVE_RESOURCE: resource,
        "dagster/retry_on_asset_or_op_failure": "false",
    }
    if max_runtime is not None:
        tags["dagster/max_runtime"] = str(int(max_runtime.total_seconds()))
    return tags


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
    max_runtime: timedelta = DEFAULT_MAX_RUNTIME,
    schedule: Schedule | Refresh | None = None,
    default_cron: str = DAILY_CRON,
    connection: str | None = None,
) -> dg.Definitions:
    """``run`` receives the process environment and returns run metadata.

    A ``connection`` is one of several a source lists, such as BigQuery's: it
    is listed as ``<source>.<connection>``, keeps its settings in
    ``<source>_<connection>.json``, loads the ``<connection>`` target and is
    serialized on its own."""
    listing = source if connection is None else f"{source}.{connection}"
    if not config.enabled(listing):
        return dg.Definitions()
    if connection is None:
        require_files(env, source, local_only=local_only)
    else:
        require_files(
            env, connection, local_only=local_only, settings=f"{source}_{connection}"
        )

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
        tags=job_tags(listing.replace(".", "-").replace("_", "-"), max_runtime),
    )
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    timer = refresh_schedule(
        job,
        cron=schedule.refresh or default_cron,
        time_zone=config.reporting_time_zone,
        setting=f"sources.{listing}.schedule.refresh",
        start=schedule.start if isinstance(schedule, Schedule) else None,
    )
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])


def refresh_schedule(
    job: str,
    *,
    cron: str,
    time_zone: str,
    setting: str,
    start: datetime | None = None,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule``, stopped at first. A tick skips
    before ``start`` and while a run of ``job`` is queued, running or
    canceling; the next run resumes from saved progress anyway. ``setting``
    names the cron's client.yaml path in errors."""

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        tick = _tick(context)
        if start is not None and tick < start:
            yield dg.SkipReason(f"Before schedule.start {start.isoformat()}")
            return
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        yield dg.RunRequest(run_key=f"{job}:{tick.isoformat()}", tags=REFRESH_PRIORITY)

    try:
        return dg.ScheduleDefinition(
            name=f"{job.removesuffix('_load')}_refresh_schedule",
            job_name=job,
            cron_schedule=cron,
            execution_timezone=time_zone,
            execution_fn=evaluate,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )
    except dg.DagsterInvalidDefinitionError as error:
        raise ConfigError(
            f"Invalid schedule in client.yaml {setting}: {error}"
        ) from None


def require_files(
    env: Mapping[str, str],
    source: str,
    *,
    local_only: bool = False,
    settings: str | None = None,
) -> None:
    """Fail definition load unless the settings file (``<settings>.json``,
    by default ``<source>.json``) and, remotely, the warehouse credential file
    of ``source``'s target are readable."""
    files = [
        (SECRETS_ROOT_VARIABLE, settings_path(env, settings or source)),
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
