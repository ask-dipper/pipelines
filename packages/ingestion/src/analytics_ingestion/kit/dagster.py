"""Dagster pieces the reference consumer shares (``kit.partitioned``, client
pipes, ``raw_look``).

``load_job`` makes a startable, serialized job of assets; ``require_files``
fails definition load unless a source's settings file (and, remotely, the
warehouse credential file) is readable. ``refresh_schedule`` gives a job one
schedule, ``<job without _load>_refresh_schedule``, at the cadence
``schedule.refresh`` names, in the client's reporting time zone and stopped at
first. A tick skips while a run of the job is queued, running or canceling.
An audit schedule starts running and skips while its job's refresh schedule
is off (``refresh_off``, ADR 0088), so the refresh is a source's one switch.

Each schedule carries ``analytics/schedule-role`` (ADR 0077) so operators and
tools such as Dipper can distinguish a live refresh from its companion daily or
weekly audit. Refresh schedules whose cadence client.yaml sets also carry
``cadence_tags`` (ADR 0046): the setting's path, the cadences its lane allows,
and the path of the setting that names its time of day (ADR 0063); audit
schedules carry ``analytics/time-setting`` naming ``audits.<slot>.at``.

The toolkit names no source's times (ADR 0040). client.yaml names the refresh
cadence, no faster than the source's lane, and for a daily or weekly run may
name the time of day it starts; ``cron`` turns them into a cron expression.
Every cadence follows the client's reporting time zone, the calendar dbt uses."""

import zlib
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from typing import Literal

import dagster as dg
from analytics_client_config import LANES, AuditSlot, Cadence, Refresh
from analytics_client_config.lanes import in_lane
from analytics_client_config.run_tags import (
    EXCLUSIVE_RESOURCE,
    LOADS_RAW,
    STARTABLE,
    WORK_LANE,
)
from dagster._core.definitions.run_request import InstigatorType
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)
from dagster._core.scheduler.instigation import InstigatorStatus

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import (
    SECRETS_ROOT_VARIABLE,
    read_settings,
    readable,
    settings_path,
    target,
)
from analytics_ingestion.kit.source_encryption import KEY_PATH, PUBLIC_KEY

# Run monitoring stops a run that outlives its bounded reads and load.
DEFAULT_MAX_RUNTIME = timedelta(hours=1)
# Names the dataset a startable load's rows land in, so a tool such as Dipper
# can say where a source's data goes. A name only, never where the warehouse is
# or how to sign in to it.
DATASET = "analytics/dataset"
# Tags on a schedule whose cadence client.yaml sets, so a tool such as Dipper
# can change it: the setting's path, and the cadences the source's lane allows,
# fastest first and separated by spaces.
CADENCE_SETTING = "analytics/cadence-setting"
CADENCES_ALLOWED = "analytics/cadences"
# Role a schedule plays for its job (ADR 0077): live refresh vs queued daily
# or weekly audit.
SCHEDULE_ROLE = "analytics/schedule-role"
ScheduleRole = Literal["refresh", "daily_audit", "weekly_audit"]
REFRESH_ROLE: ScheduleRole = "refresh"
DAILY_AUDIT_ROLE: ScheduleRole = "daily_audit"
WEEKLY_AUDIT_ROLE: ScheduleRole = "weekly_audit"
# The path of the setting that names a daily or weekly run's time of day, on
# both refresh and audit schedules (ADR 0063, ADR 0077).
TIME_SETTING = "analytics/time-setting"
# The hour, in the reporting time zone, of each kind of daily or weekly run:
# background runs early, and refreshes once the sources have settled the day
# before.
NIGHTLY_HOUR = 1
REFRESH_HOUR = 6
_STEP_MINUTES: Mapping[Cadence, int] = {
    "every_5_minutes": 5,
    "every_15_minutes": 15,
    "every_30_minutes": 30,
}


def cron(
    cadence: Cadence, name: str, hour: int = REFRESH_HOUR, at: time | None = None
) -> str:
    """The cron expression of the schedule ``name`` at ``cadence``.

    A daily or weekly run starts at ``at`` when the client names it.
    Otherwise the minute is a stable offset derived from the name, so
    schedules at one cadence do not all start together, in ``hour``. Weekly
    runs fall on Sunday."""
    offset = zlib.crc32(name.encode())
    if cadence in _STEP_MINUTES:
        step = _STEP_MINUTES[cadence]
        return f"{offset % step}-59/{step} * * * *"
    minute = offset % 60
    if cadence == "hourly":
        return f"{minute} * * * *"
    if at is not None:
        minute, hour = at.minute, at.hour
    return f"{minute} {hour} * * {'0' if cadence == 'weekly' else '*'}"


def schedule_tags(block: str, cadences: tuple[Cadence, ...]) -> dict[str, str]:
    """The tags of the refresh schedule whose ``<block>.schedule`` client.yaml
    sets, where ``cadences`` are the ones it may take, fastest first."""
    return {
        SCHEDULE_ROLE: REFRESH_ROLE,
        CADENCE_SETTING: f"{block}.schedule.refresh",
        CADENCES_ALLOWED: " ".join(cadences),
        TIME_SETTING: f"{block}.schedule.at",
    }


def audit_schedule_tags(
    listing: str, slot: AuditSlot, block: str | None = None
) -> dict[str, str]:
    """The tags of a daily or weekly audit schedule whose time of day
    ``<block or sources.<listing>>.schedule.audits.<slot>.at`` sets (ADR 0077)."""
    role = DAILY_AUDIT_ROLE if slot == "daily" else WEEKLY_AUDIT_ROLE
    prefix = block or f"sources.{listing}"
    return {
        SCHEDULE_ROLE: role,
        TIME_SETTING: f"{prefix}.schedule.audits.{slot}.at",
    }


def cadence_tags(listing: str, block: str | None = None) -> dict[str, str]:
    """The tags of the schedule that ``<block or sources.<listing>>.schedule``
    times, where ``listing`` is a source or ``<source>.<connection>``."""
    source = listing.partition(".")[0]
    return schedule_tags(block or f"sources.{listing}", in_lane(LANES[source]))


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


def load_job(
    name: str,
    assets: list[dg.AssetsDefinition] | dg.AssetSelection,
    tags: dict[str, str],
    about: str = "",
) -> UnresolvedAssetJobDefinition:
    """A startable job that loads raw data, with ``tags`` from ``job_tags``."""
    # The description is ``about`` or the first asset's. The steps take turns
    # in the run's process: they write one dlt pipeline, whose working folder
    # and destination take one writer at a time, as the exclusive-resource tag
    # keeps runs apart.
    description = about or (
        assets[0].descriptions_by_key[assets[0].key] if isinstance(assets, list) else ""
    )
    return dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=name,
        selection=assets,
        description=description,
        tags={**tags, **STARTABLE, **LOADS_RAW},
        executor_def=dg.in_process_executor,
    )


@dataclass(frozen=True)
class ScheduleSpec:
    """Identity, discovery tags and operator description of a refresh schedule."""

    job: str
    tags: Mapping[str, str]
    description: str


RefreshRequests = Callable[
    [dg.ScheduleEvaluationContext], Iterator[dg.RunRequest | dg.SkipReason]
]


def _refresh_name(job: str) -> str:
    return f"{job.removesuffix('_load')}_refresh_schedule"


def refresh_schedule(
    spec: ScheduleSpec,
    schedule: Refresh,
    time_zone: str,
    requests: RefreshRequests | None = None,
) -> dg.ScheduleDefinition:
    """``<job without _load>_refresh_schedule`` at ``schedule.refresh``,
    stopped at first and carrying ``spec.tags``, which name its client.yaml
    setting. A tick skips while a run of ``spec.job`` is queued, running or
    canceling. Otherwise it runs the whole job once, or delegates to
    ``requests`` for partition and asset selection."""
    job = spec.job

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        if (skip := busy(context, job)) is not None:
            yield skip
            return
        if requests is not None:
            yield from requests(context)
            return
        at = tick(context)
        yield dg.RunRequest(run_key=f"{job}:{at.isoformat()}", tags=REFRESH_PRIORITY)

    name = _refresh_name(job)
    return dg.ScheduleDefinition(
        name=name,
        job_name=job,
        description=spec.description,
        cron_schedule=cron(schedule.refresh, name, at=schedule.at),
        execution_timezone=time_zone,
        execution_fn=evaluate,
        tags=dict(spec.tags),
        default_status=dg.DefaultScheduleStatus.STOPPED,
    )


def require_files(
    env: Mapping[str, str],
    source: str,
    *,
    settings: str | None = None,
) -> None:
    """Fail definition load unless the settings file (``<settings>.json``,
    by default ``<source>.json``) and, remotely, the warehouse credential file
    of ``source``'s target are readable. CI loads no source (ADR 0029), so
    there definitions load without them and every load refuses its target."""
    if env.get("ANALYTICS_ENVIRONMENT") == "ci":
        return
    source_path = settings_path(env, settings or source)
    files = [
        (SECRETS_ROOT_VARIABLE, source_path),
        *target(env, source).credential_files(),
    ]
    for name, path in files:
        if not readable(path):
            raise ValueError(f"{name}: {path} must be readable before activation")
    if env.get(KEY_PATH) or (source_path.parent / PUBLIC_KEY).exists():
        _ = read_settings(env, settings or source)


ACTIVE = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
]
REFRESH_PRIORITY = {"dagster/priority": "10"}
BACKGROUND_PRIORITY = {"dagster/priority": "-5"}


def busy(context: dg.ScheduleEvaluationContext, job: str) -> dg.SkipReason | None:
    """Why a tick starts no run of ``job``: one is queued, running or
    canceling. None when none is."""
    if context.instance.get_run_records(
        filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
    ):
        return dg.SkipReason(f"A {job} run is queued, running or canceling")
    return None


def refresh_off(
    context: dg.ScheduleEvaluationContext, job: str
) -> dg.SkipReason | None:
    """Why an audit tick starts no run of ``job``: nobody turned on the job's
    refresh schedule. None when it is on. An audit schedule starts running
    (ADR 0088), so turning the refresh on or off is the one switch a source
    has; a refresh starts stopped, so it is on only with a stored state."""
    name = _refresh_name(job)
    on = context.instance.all_instigator_state(
        instigator_type=InstigatorType.SCHEDULE,
        instigator_statuses={InstigatorStatus.RUNNING},
    )
    if any(state.instigator_name == name for state in on):
        return None
    return dg.SkipReason(f"{name} is off")


def tick(context: dg.ScheduleEvaluationContext) -> datetime:
    """The tick's time, or now for a tick still to come, as in Dagster's dry
    run: a run started from one must not save a cursor past rows yet to exist."""
    now = datetime.now(UTC)
    tick = min(context.scheduled_execution_time or now, now)
    return tick.astimezone(UTC).replace(microsecond=0)


def run_setting(run: dg.DagsterRun, op: str, name: str) -> object:
    """The value a run's configuration gives ``op``'s setting ``name``, or None."""
    ops = json_object(run.run_config.get("ops")) or {}
    config = json_object((json_object(ops.get(op)) or {}).get("config")) or {}
    return config.get(name)


def active_runs(
    instance: dg.DagsterInstance,
    *,
    job: str | None = None,
    tags: Mapping[str, str] | None = None,
) -> list[dg.DagsterRun]:
    """The runs of ``job``, or with ``tags``, that are queued, starting,
    running or canceling."""
    records = instance.get_run_records(
        filters=dg.RunsFilter(job_name=job, tags=tags, statuses=ACTIVE)
    )
    return [record.dagster_run for record in records]


def holder(
    instance: dg.DagsterInstance,
    resource: str,
    *,
    besides: str | None = None,
    queued: bool = True,
) -> dg.DagsterRun | None:
    """A run other than ``besides`` that holds exclusive resource
    ``resource``: one starting, running or canceling, or with ``queued``,
    one queued too."""
    for run in active_runs(instance, tags={EXCLUSIVE_RESOURCE: resource}):
        waiting = run.status in (
            dg.DagsterRunStatus.QUEUED,
            dg.DagsterRunStatus.NOT_STARTED,
        )
        if run.run_id != besides and (queued or not waiting):
            return run
    return None


def hold(context: dg.OpExecutionContext, resource: str, what: str) -> None:
    """Make this run the one writer of ``what``, whose runs hold exclusive
    resource ``resource``, or fail. Every job that deletes or rewrites what a
    load wrote calls it before it acts. A run started with the tag waited in
    the queue until no other run held it, and later ones wait behind it. A
    run started without takes the tag now, so no run that holds it starts
    after, and fails while another is queued or running. A caller tells the
    job what to act on and never passes the tag."""
    started_with = context.run.tags.get(EXCLUSIVE_RESOURCE) == resource
    if not started_with:
        context.instance.add_run_tags(context.run_id, {EXCLUSIVE_RESOURCE: resource})
    other = holder(
        context.instance, resource, besides=context.run_id, queued=not started_with
    )
    if other is not None:
        raise dg.Failure(
            f"A run of {what} is queued or running (run {other.run_id}); "
            "start this again once it ends."
        )
