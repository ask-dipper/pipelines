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

The toolkit names no source's times (ADR 0040). client.yaml names the refresh
cadence, no faster than the source's lane, and ``cron`` turns a cadence into a
cron expression. Every cadence follows the client's reporting time zone, the
calendar dbt uses."""

import os
import zlib
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import dagster as dg
from analytics_client_config import Cadence, Refresh, Schedule
from analytics_client_config.lanes import allowed
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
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
# Names the dataset a startable load's rows land in, so a tool such as Dipper
# can say where a source's data goes. A name only, never where the warehouse is
# or how to sign in to it.
DATASET = "analytics/dataset"
# Tags on a schedule whose cadence client.yaml sets, so a tool such as Dipper
# can change it: the setting's path, and the cadences the source's lane allows,
# fastest first and separated by spaces.
CADENCE_SETTING = "analytics/cadence-setting"
CADENCES_ALLOWED = "analytics/cadences"
# The hour, in the reporting time zone, of each kind of daily or weekly run:
# background runs early, and refreshes once the sources have settled the day
# before.
NIGHTLY_HOUR = 1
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
) -> dg.Definitions:
    """``run`` receives the process environment and returns run metadata.
    A source of daily reports wraps its loader in ``Windowed``: its job takes
    optional ``start`` and ``end`` settings (``DaysConfig``). ``job`` names the
    job and the dataset its rows land in."""
    if not config.enabled(source):
        return dg.Definitions()
    require_files(env, source, local_only=local_only)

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

    tags = {
        **job_tags(source.replace("_", "-"), max_runtime),
        **dataset_tag(job.dataset),
    }
    capture = load_job(job.name, [materialize], tags)
    if schedule is None:
        return dg.Definitions(assets=[materialize], jobs=[capture])
    timer = refresh_schedule(
        job.name,
        tags=cadence_tags(source),
        schedule=schedule,
        time_zone=config.reporting_time_zone,
    )
    return dg.Definitions(assets=[materialize], jobs=[capture], schedules=[timer])


def load_job(
    name: str, assets: list[dg.AssetsDefinition], tags: dict[str, str], about: str = ""
) -> UnresolvedAssetJobDefinition:
    """A startable job of ``assets``, with ``tags`` from ``job_tags``."""
    # The description is ``about`` or the first asset's. The steps take turns
    # in the run's process: they write one dlt pipeline, whose working folder
    # and destination take one writer at a time, as the exclusive-resource tag
    # keeps runs apart.
    return dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=name,
        selection=assets,
        description=about or assets[0].descriptions_by_key[assets[0].key],
        tags={**tags, **STARTABLE},
        executor_def=dg.in_process_executor,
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
        at = tick(context)
        if start is not None and at < start:
            yield dg.SkipReason(f"Before schedule.start {start.isoformat()}")
            return
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued, running or canceling")
            return
        yield dg.RunRequest(run_key=f"{job}:{at.isoformat()}", tags=REFRESH_PRIORITY)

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
    of ``source``'s target are readable. CI loads no source (ADR 0029), so
    there definitions load without them and every load refuses its target."""
    if env.get("ANALYTICS_ENVIRONMENT") == "ci":
        return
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


def tick(context: dg.ScheduleEvaluationContext) -> datetime:
    """The tick's time, or now for a tick still to come, as in Dagster's dry
    run: a run started from one must not save a cursor past rows yet to exist."""
    now = datetime.now(UTC)
    tick = min(context.scheduled_execution_time or now, now)
    return tick.astimezone(UTC).replace(microsecond=0)
