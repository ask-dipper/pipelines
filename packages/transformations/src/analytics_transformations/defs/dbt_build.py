"""Build the client's dbt project after loads change raw data.

``dbt.build_after_loads`` in client.yaml starts the sensor here; without it the
sensor starts stopped and ``dbt_build`` runs only when started by hand. The
sensor watches runs in the ingestion code location (``deploy/dagster``'s
workspace names it), the only place that writes raw data. When one or more
runs there have succeeded since its last look, it asks for one build, which
waits its turn in the run queue behind the loads. While a build is still
waiting to start, newer loads ask for none: that build reads them too. Each
build is ``dbt build`` on the client's project at ``DBT_PROJECT_DIR``, through
``analytics-dbt``, so it builds the toolkit's staging the client enables, the
client's own marts and every test in one run (ADR 0037, ADR 0044). The
models build in the environment's namespace, as the docs site documents them.
"""

import os
import subprocess
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import dagster as dg
from analytics_client_config import load

from analytics_transformations.client_dbt import executable
from analytics_transformations.defs.dbt_docs import docs_namespace

JOB_NAME = "dbt_build"
SENSOR_NAME = "dbt_build_after_loads"
# The ingestion code location's name in deploy/dagster/workspace.yaml.
INGESTION_LOCATION = "ingestion"
# Its health check proves the code location runs; it writes no data.
NOT_LOADS = frozenset({"scaffold_check"})
TIMEOUT_SECONDS = 3 * 60 * 60
# A build that has been asked for and has not started yet.
WAITING = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
]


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


def build_command(env: Mapping[str, str], target: str) -> list[str]:
    project = env["DBT_PROJECT_DIR"]
    return [
        executable("analytics-dbt"),
        "build",
        "--project-dir",
        project,
        "--profiles-dir",
        env.get("DBT_PROFILES_DIR", project),
        "--target-path",
        target,
        "--no-partial-parse",
    ]


def build(env: Mapping[str, str]) -> None:
    """Run ``dbt build`` on the client's project; raise when it fails."""
    namespace = docs_namespace(env)
    with tempfile.TemporaryDirectory() as directory:
        run_env = {
            **env,
            "DBT_NAMESPACE": namespace,
            "DBT_LOG_PATH": directory,
            "DO_NOT_TRACK": "1",
        }
        try:
            _ = subprocess.run(
                build_command(env, directory),
                env=run_env,
                timeout=TIMEOUT_SECONDS,
                check=True,
            )
        except subprocess.CalledProcessError as error:
            message = f"dbt build failed with exit code {error.returncode}"
            raise RuntimeError(message) from None
        except subprocess.TimeoutExpired:
            message = f"dbt build ran longer than {TIMEOUT_SECONDS} seconds"
            raise RuntimeError(message) from None


@dg.op(description="Run dbt build on the client's project.")
def build_dbt_project(context: dg.OpExecutionContext) -> None:
    build(os.environ)
    context.log.info("dbt build passed")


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
            "Build the client's dbt project: the toolkit staging it enables, "
            "its own models and every test."
        ),
        executor_def=dg.in_process_executor,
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
