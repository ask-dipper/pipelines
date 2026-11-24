"""Build the client's dbt project after loads change raw data.

``dbt.build_after_loads`` in client.yaml starts the sensor here; without it the
sensor starts stopped and ``dbt_build`` runs only when started by hand. The
sensor watches runs in the ingestion code location (``deploy/dagster``'s
workspace names it), the only place that writes raw data. When one or more
runs there have succeeded since its last look, it asks for one build, which
waits in the run queue for a place and for any build still running, and
where the instance has room runs beside a load (ADR 0057). While a build is still
waiting to start, newer loads ask for none: that build reads them too. Each
build is ``dbt build`` on the client's project, through ``analytics-dbt``, so
it builds the toolkit's staging the client enables, the client's own marts and
every test in one run (ADR 0037, ADR 0044). The project is the image's copy, or
the client repository's latest commit when one is mounted. A run with a
``ref`` reads the project and client.yaml from that commit (``client_project``).
The models build in the environment's namespace, as the
docs site documents them. ``dbt_build`` is safe to start by hand, so it carries
the startable tag that Dagster's API reports to tools such as Dipper.
"""

import os
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
from analytics_client_config import load
from analytics_client_config.run_tags import STARTABLE, WORK_LANE
from pydantic import Field

from analytics_transformations.client_project import client_project
from analytics_transformations.dbt_runs import dbt_build
from analytics_transformations.defs.dbt_docs import DBT_PROJECT, docs_namespace

JOB_NAME = "dbt_build"
SENSOR_NAME = "dbt_build_after_loads"
# The ingestion code location's name in deploy/dagster/workspace.yaml.
INGESTION_LOCATION = "ingestion"
# Its health check proves the code location runs; it writes no data.
NOT_LOADS = frozenset({"scaffold_check"})
# A build that has been asked for and has not started yet.
WAITING = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
]


class BuildConfig(dg.Config):
    """Which revision of the client project to build."""

    ref: str | None = Field(
        default=None,
        description=(
            "Build the project and client.yaml from this branch, tag or commit "
            "ID in the mounted client repository. Omit to use the default project."
        ),
    )


@dataclass(frozen=True)
class FinishedRun:
    """A run that succeeded, with when Dagster last updated it."""

    run_id: str
    job: str
    location: str | None
    updated: datetime


@dataclass(frozen=True)
class Decision:
    """What one sensor tick does, and the cursor it leaves."""

    request: dg.RunRequest | dg.SkipReason
    cursor: str


def is_load(run: FinishedRun) -> bool:
    return run.location == INGESTION_LOCATION and run.job not in NOT_LOADS


def decide(
    runs: Iterable[FinishedRun], cursor: str | None, build_waiting: bool
) -> Decision:
    """Ask for a build when loads succeeded after ``cursor``.

    ``runs`` are the successful runs Dagster updated after ``cursor``, in any
    code location. The new cursor is the latest update seen, so each run is
    considered once. With no cursor yet, the sensor starts from now: loads
    from before it ran ask for no build."""
    seen = sorted(runs, key=lambda run: run.updated)
    if cursor is None:
        now = datetime.now(UTC).isoformat()
        return Decision(dg.SkipReason("Watching loads from now on"), now)
    latest = seen[-1].updated.isoformat() if seen else cursor
    loads = [run for run in seen if is_load(run)]
    if not loads:
        return Decision(dg.SkipReason("No load has succeeded since"), latest)
    if build_waiting:
        reason = "A build is waiting to start and will read these loads"
        return Decision(dg.SkipReason(reason), latest)
    names = ", ".join(sorted({run.job for run in loads}))
    request = dg.RunRequest(
        run_key=f"{JOB_NAME}:{loads[-1].run_id}",
        tags={"analytics/after-loads": names[:255]},
    )
    return Decision(request, latest)


def build(env: Mapping[str, str], ref: str | None = None) -> str | None:
    """Build in the environment's namespace and return the commit it built.
    An explicit ref pins the project and client.yaml to the same commit."""
    with (
        client_project(env, ref, config_from_ref=ref is not None) as project,
        tempfile.TemporaryDirectory(prefix="dbt-build-") as target,
    ):
        dbt_build(
            project.environment(env), project.path, docs_namespace(env), Path(target)
        )
    return project.commit


@dg.op(description="Run dbt build on the client's project.")
def build_dbt_project(context: dg.OpExecutionContext, config: BuildConfig) -> None:
    commit = build(os.environ, config.ref)
    built = f"commit {commit}" if commit else "the image's project"
    context.log.info("dbt build passed on %s", built)
    if config.ref is not None and commit is not None:
        context.add_output_metadata({"commit": dg.MetadataValue.text(commit)})


def _finished(record: dg.RunRecord) -> FinishedRun:
    run = record.dagster_run
    origin = run.remote_job_origin
    return FinishedRun(
        run_id=run.run_id,
        job=run.job_name,
        location=origin.location_name if origin is not None else None,
        updated=record.update_timestamp,
    )


def _tick(context: dg.SensorEvaluationContext) -> dg.RunRequest | dg.SkipReason:
    instance = context.instance
    cursor = context.cursor
    records: Sequence[dg.RunRecord] = (
        instance.get_run_records(
            filters=dg.RunsFilter(
                statuses=[dg.DagsterRunStatus.SUCCESS],
                updated_after=datetime.fromisoformat(cursor),
            )
        )
        if cursor
        else ()
    )
    waiting = instance.get_run_records(
        filters=dg.RunsFilter(job_name=JOB_NAME, statuses=WAITING), limit=1
    )
    decision = decide(map(_finished, records), cursor or None, bool(waiting))
    context.update_cursor(decision.cursor)
    return decision.request


def build_definitions(build_after_loads: bool) -> dg.Definitions:
    job = dg.JobDefinition(
        graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[build_dbt_project]),
        description=(
            "Build the client's dbt project: the toolkit staging its sources "
            "enable, its own models and every test. Safe to start at any time; "
            "a run waits for a build already running. With a mounted client "
            "repository it reads the latest committed project unless a ref is set."
        ),
        executor_def=dg.in_process_executor,
        tags={**STARTABLE, **WORK_LANE, **DBT_PROJECT},
    )
    sensor = dg.SensorDefinition(
        name=SENSOR_NAME,
        evaluation_fn=_tick,
        job=job,
        minimum_interval_seconds=60,
        description="Starts dbt_build once loads have changed raw data.",
        default_status=(
            dg.DefaultSensorStatus.RUNNING
            if build_after_loads
            else dg.DefaultSensorStatus.STOPPED
        ),
    )
    return dg.Definitions(jobs=[job], sensors=[sensor])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(load(os.environ).dbt.build_after_loads)
