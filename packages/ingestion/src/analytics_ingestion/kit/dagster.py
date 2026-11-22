"""Dagster pieces the sources share.

``manual_capture`` gives a kit source one serialized job. The job exists only
when client.yaml lists the source and its settings file (and, remotely, the
warehouse credential file) is readable (``require_files``). A source that
passes a ``schedule`` from client.yaml also gets one schedule for the job
(``refresh_schedule``), named like Shopify's
``<job without _load>_refresh_schedule``, at the cadence ``schedule.refresh``
names, in the client's reporting time zone and stopped at first. A tick skips
before ``schedule.start`` and while a run of the job is queued, running or
canceling. Without a schedule, the job runs only by hand.

Each schedule whose cadence client.yaml sets carries ``cadence_tags`` (ADR
0046): the setting's path and the cadences its lane allows.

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
from analytics_client_config import Cadence, Refresh, Schedule
from analytics_client_config.lanes import allowed
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from pydantic import Field

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.kit.runtime import (
    SECRETS_ROOT_VARIABLE,
    readable,
    settings_path,
    target,
)
from analytics_ingestion.kit.window import DayRequest, pieces

Metadata = dict[str, str | int | list[str]]
Run = Callable[[Mapping[str, str]], Metadata]


@dataclass(frozen=True)
class Windowed:
    """A loader of daily reports, as ``manual_capture``'s ``run``: its job
    takes optional ``start`` and ``end`` settings and ``load`` receives them
    as a request, or None to read recent days. A request longer than
    ``largest`` days reaches ``load`` as pieces, oldest first, each loaded
    before the next is read."""

    load: Callable[[Mapping[str, str], DayRequest | None], Metadata]
    largest: int

    def run(self, env: Mapping[str, str], request: DayRequest | None) -> Metadata:
        """Recent days, or every piece of the ``request``. A piece that fails
        stops the run and keeps the pieces already loaded."""
        if request is None:
            return self.load(env, None)
        cut = pieces(request, self.largest, datetime.now(UTC).date())
        total: Metadata = {}
        for piece in cut:
            for name, value in self.load(env, piece).items():
                total[name] = _sum(total.get(name), value)
        end = "" if request.end is None else request.end.isoformat()
        return {
            **total,
            "pieces": len(cut),
            "requested_start": request.start.isoformat(),
            "requested_end": end,
        }


def _sum(
    so_far: str | int | list[str] | None, value: str | int | list[str]
) -> str | int | list[str]:
    """Counts and lists add up across pieces; text keeps the last piece's."""
    if isinstance(so_far, int) and isinstance(value, int):
        return so_far + value
    if isinstance(so_far, list) and isinstance(value, list):
        return [*so_far, *value]
    return value


# Run monitoring stops a run that outlives its bounded reads and load.
DEFAULT_MAX_RUNTIME = timedelta(hours=1)
# Runs that share this tag's value never overlap; Dagster's run coordinator
# limits each value to one run.
EXCLUSIVE_RESOURCE = "analytics/exclusive-resource"
# The lane a run queues in. Dagster's run coordinator runs one run of each
# lane at a time, so a short check of a draft never waits behind a long load
# where the instance has room for both (ADR 0054).
RUN_LANE = "analytics/run-lane"
WORK_LANE = {RUN_LANE: "work"}
CHECK_LANE = {RUN_LANE: "check"}
# Marks a job that a person or an outside tool may start by hand: a load that
# is safe to repeat, with a description and described run settings that
# Dagster's API reports. Reconciliation, history and trial jobs carry no mark.
STARTABLE = {"analytics/startable": "true"}
# Names the dataset a startable load's rows land in, so a tool such as Dipper
# can say where a source's data goes. A name only, never where the warehouse is
# or how to sign in to it.
DATASET = "analytics/dataset"
# Tags on a schedule whose cadence client.yaml sets, so a tool such as Dipper
# can change it: the setting's path, and the cadences the source's lane allows,
# fastest first and separated by spaces.
CADENCE_SETTING = "analytics/cadence-setting"
CADENCES_ALLOWED = "analytics/cadences"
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


def cadence_tags(listing: str) -> dict[str, str]:
    """The tags of the schedule that ``sources.<listing>.schedule.refresh``
    times, where ``listing`` is a source or ``bigquery.<connection>``."""
    return {
        CADENCE_SETTING: f"sources.{listing}.schedule.refresh",
        CADENCES_ALLOWED: " ".join(allowed(listing.split(".")[0])),
    }


def dataset_tag(dataset: str) -> dict[str, str]:
    """The tag that names ``dataset`` as where a load's rows land."""
    return {DATASET: dataset}


def job_tags(resource: str, max_runtime: timedelta | None) -> dict[str, str]:
    """Tags of a load job: in the work lane, serialized on ``resource``, never
    retried in place (the next run resumes from saved progress) and stopped
    after ``max_runtime``, unless that is None."""
    tags = {
        EXCLUSIVE_RESOURCE: resource,
        **WORK_LANE,
        "dagster/retry_on_asset_or_op_failure": "false",
    }
    if max_runtime is not None:
        tags["dagster/max_runtime"] = str(int(max_runtime.total_seconds()))
    return tags


class DaysConfig(dg.Config):
    """One run of a daily report source. With no settings it reads recent
    days; with a start it reads exactly the days asked for."""

    start: str | None = Field(
        default=None,
        description="First day to read, as YYYY-MM-DD in the source's own "
        "time zone. Leave it out to read recent days from where the last run "
        "stopped.",
    )
    end: str | None = Field(
        default=None,
        description="Last day to read, included, as YYYY-MM-DD. Needs a "
        "start. Defaults to the last day the source can report.",
    )


@dataclass(frozen=True)
class Load:
    """A load job's name and the dataset its rows land in."""

    name: str
    dataset: str


def manual_capture(
    config: ClientConfig,
    env: Mapping[str, str],
    *,
    source: str,
    asset: str,
    job: Load,
    kinds: set[str],
    description: str,
    run: Run | Windowed,
    local_only: bool = False,
    max_runtime: timedelta = DEFAULT_MAX_RUNTIME,
    schedule: Schedule | Refresh | None = None,
    connection: str | None = None,
) -> dg.Definitions:
    """``run`` receives the process environment and returns run metadata.
    A source of daily reports wraps its loader in ``Windowed``: its job takes
    optional ``start`` and ``end`` settings (``DaysConfig``). ``job`` names the
    job and the dataset its rows land in.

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

    decorate = dg.asset(
        name=asset,
        key_prefix=["raw", source],
        group_name=source,
        kinds=kinds,
        description=description,
    )
    if isinstance(run, Windowed):
        days = run.run

        @decorate
        def materialize(config: DaysConfig) -> dg.MaterializeResult[None]:
            request = DayRequest.parse(config.start, config.end)
            return dg.MaterializeResult(value=None, metadata=days(os.environ, request))

    else:
        whole = run

        @decorate
        def materialize() -> dg.MaterializeResult[None]:
            return dg.MaterializeResult(value=None, metadata=whole(os.environ))

    resource = listing.replace(".", "-").replace("_", "-")
    tags = {**job_tags(resource, max_runtime), **dataset_tag(job.dataset)}
    capture = load_job(job.name, materialize, tags)
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    timer = refresh_schedule(
        job.name,
        tags=cadence_tags(listing),
        schedule=schedule,
        time_zone=config.reporting_time_zone,
    )
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])


def load_job(
    name: str, asset: dg.AssetsDefinition, tags: Mapping[str, str]
) -> UnresolvedAssetJobDefinition:
    """A startable job that materializes ``asset``, described as it is, with
    ``tags`` from ``job_tags``."""
    # The pinned Dagster factory's return type is partially untyped.
    return dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=name,
        selection=[asset],
        description=asset.descriptions_by_key[asset.key],
        tags={**tags, **STARTABLE},
    )


def refresh_schedule(
    job: str,
    *,
    tags: Mapping[str, str],
    schedule: Schedule | Refresh,
    time_zone: str,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule`` at ``schedule.refresh``,
    stopped at first and carrying ``tags``, which name its client.yaml setting.
    A tick skips before a ``Schedule``'s start and while a run of ``job`` is
    queued, running or canceling; the next run resumes from saved progress
    anyway."""
    start = schedule.start if isinstance(schedule, Schedule) else None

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

    name = f"{job.removesuffix('_load')}_refresh_schedule"
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        cron_schedule=cron(schedule.refresh, name),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=dict(tags),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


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
            tags=cadence_tags(spec.source),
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
