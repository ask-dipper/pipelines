"""One job per client.yaml BigQuery connection, with an optional schedule.

Each connection registers asset ``raw/bigquery/<name>`` for all its tables,
job ``bigquery_<name>_load`` and, with a ``schedule`` block, the stopped
schedule ``bigquery_<name>_schedule``. The schedule runs on ``schedule.refresh``
(default daily at 06:00 in the reporting time zone), skips ticks before
``schedule.start`` and skips while a run of the job is queued or running.
"""

import os
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime

import dagster as dg
from analytics_client_config import Schedule

from analytics_ingestion.bigquery.runtime import load_connection, settings_file
from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.runtime import readable, settings_path, target

DEFAULT_REFRESH = "0 6 * * *"
ACTIVE = [
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
]


def _schedule(
    name: str, job: str, schedule: Schedule, time_zone: str
) -> dg.ScheduleDefinition:
    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        tick = context.scheduled_execution_time or datetime.now(UTC)
        if tick < schedule.start:
            yield dg.SkipReason(f"Before schedule.start {schedule.start.isoformat()}")
            return
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A {job} run is queued or running")
            return
        yield dg.RunRequest(run_key=f"{job}:{tick.astimezone(UTC).isoformat()}")

    try:
        return dg.ScheduleDefinition(
            name=f"bigquery_{name}_schedule",
            job_name=job,
            cron_schedule=schedule.refresh or DEFAULT_REFRESH,
            execution_timezone=time_zone,
            execution_fn=evaluate,
            default_status=dg.DefaultScheduleStatus.STOPPED,
        )
    except dg.DagsterInvalidDefinitionError as error:
        raise ValueError(
            f"Invalid client.yaml sources.bigquery.{name}.schedule.refresh: {error}"
        ) from None


def _connection(
    config: ClientConfig, env: Mapping[str, str], name: str
) -> dg.Definitions:
    connection = config.sources.bigquery[name]
    files = [
        ("ANALYTICS_SOURCE_SECRETS_ROOT", settings_path(env, settings_file(name))),
        *target(env, name).credential_files(),
    ]
    for variable, path in files:
        if not readable(path):
            raise ValueError(f"{variable}: {path} must be readable before activation")
    tables = ", ".join(f"{t} ({s.mode})" for t, s in connection.tables.items())

    @dg.asset(
        name=name,
        key_prefix=["raw", "bigquery"],
        group_name="bigquery",
        kinds={"dlt", "bigquery"},
        description=(
            f"BigQuery {connection.project}.{connection.dataset} tables loaded "
            f"into raw_{name}: {tables}."
        ),
    )
    def materialize() -> dg.MaterializeResult[None]:
        metadata: dict[str, int | list[str]] = {}
        for report in load_connection(os.environ, name):
            metadata[f"{report.table}_rows"] = report.row_count
            metadata[f"{report.table}_load_ids"] = list(report.load_ids)
        return dg.MaterializeResult(value=None, metadata=metadata)

    job = f"bigquery_{name}_load"
    # The pinned Dagster factory's return type is partially untyped.
    load = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
        name=job,
        selection=[materialize],
        tags={
            "analytics/exclusive-resource": f"bigquery-{name.replace('_', '-')}",
            "dagster/retry_on_asset_or_op_failure": "false",
            # Run monitoring stops a run that outlives its reads and loads.
            "dagster/max_runtime": "3600",
        },
    )
    schedules: list[dg.ScheduleDefinition] = []
    if connection.schedule is not None:
        schedules.append(
            _schedule(name, job, connection.schedule, config.reporting_time_zone)
        )
    return dg.Definitions(assets=[materialize], jobs=[load], schedules=schedules)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    return dg.Definitions.merge(
        *(_connection(config, env, name) for name in config.sources.bigquery)
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
