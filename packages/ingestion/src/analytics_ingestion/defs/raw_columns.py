"""Add the raw columns a new release declares, right after it starts (ADR 0066).

A release can declare a column a source's raw table doesn't have yet, and a
staging model can read it at once; dlt adds the column only on the source's
next load, so a dbt build before then fails. ``raw_columns_add`` adds the
columns one enabled source declares to its existing raw tables
(``source_data.add_declared_columns``), nullable, without loading rows.

The ``raw_columns_after_upgrade`` sensor starts it. It records, per enabled
source, a fingerprint of the columns the source declares once a run for that
fingerprint succeeded, so it asks again only when a release changes them or
a source is turned on. A failed run is asked for again, up to ``ATTEMPTS``
runs per fingerprint. Each run carries its source's exclusive-resource tag,
so it never runs beside that source's load; a run started without that tag
is refused. Both register while client.yaml turns on a source that declares
its columns.
"""

import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import dagster as dg
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, WORK_LANE
from dlt.common.schema.typing import TTableSchemaColumns
from pydantic import Field

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.declared_columns import DECLARED
from analytics_ingestion.source_data import add_declared_columns, resource_tag

JOB_NAME = "raw_columns_add"
SENSOR_NAME = "raw_columns_after_upgrade"
FINGERPRINT_TAG = "analytics/raw-columns-fingerprint"
ATTEMPTS = 3
MAX_SECONDS = 600
_WAITING = (
    dg.DagsterRunStatus.QUEUED,
    dg.DagsterRunStatus.NOT_STARTED,
    dg.DagsterRunStatus.STARTING,
    dg.DagsterRunStatus.STARTED,
    dg.DagsterRunStatus.CANCELING,
)


class RawColumnsConfig(dg.Config):
    """Which source's raw tables get its declared columns."""

    source: str = Field(
        description=(
            "The source as client.yaml lists it, such as shopify_orders. "
            "The run needs that source's analytics/exclusive-resource tag."
        )
    )


@dg.op(
    description="Add a source's declared columns its raw tables lack.",
    out=dg.Out(dg.Nothing),
)
def add_raw_columns(
    context: dg.OpExecutionContext, config: RawColumnsConfig
) -> dg.Output[None]:
    source = config.source
    if source not in DECLARED:
        raise dg.Failure(f"{source} declares no columns; its loads infer them")
    if not client_config().enabled(source):
        raise dg.Failure(f"client.yaml doesn't turn {source} on")
    wanted = resource_tag(source)
    if context.run.tags.get(EXCLUSIVE_RESOURCE) != wanted:
        raise dg.Failure(
            f"Start the run with the tag {EXCLUSIVE_RESOURCE}={wanted}, so it "
            f"never runs beside a load of {source}"
        )
    added = add_declared_columns(os.environ, source)
    for table, names in added.items():
        context.log.info("Added to %s: %s", table, ", ".join(names))
    if not added:
        context.log.info("%s's raw tables have every declared column", source)
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(source),
            "added": dg.MetadataValue.json(added),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[add_raw_columns]),
    description=(
        "Add to a source's existing raw tables the columns this release "
        "declares that they lack, nullable, so dbt can read them before the "
        "source's next load. Creates no table and loads no rows. Started by "
        f"the {SENSOR_NAME} sensor."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **WORK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


def fingerprint(tables: Mapping[str, TTableSchemaColumns]) -> str:
    """What decides the columns ``add_raw_columns`` adds for a source."""
    shape = sorted(
        (table, name, hint.get("data_type"), hint.get("precision"), hint.get("scale"))
        for table, hints in tables.items()
        for name, hint in hints.items()
    )
    return hashlib.sha256(json.dumps(shape).encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Decision:
    requests: list[dg.RunRequest]
    cursor: dict[str, str]


def decide(
    fingerprints: Mapping[str, str],
    recorded: Mapping[str, str],
    runs: Mapping[str, Sequence[dg.DagsterRunStatus]],
) -> Decision:
    """The runs to ask for and the fingerprints to record, given each enabled
    source's fingerprint, those recorded and the statuses of the runs for
    each ``<source>:<fingerprint>``."""
    cursor = {s: f for s, f in recorded.items() if s in fingerprints}
    requests: list[dg.RunRequest] = []
    for source, current in sorted(fingerprints.items()):
        if recorded.get(source) == current:
            continue
        key = f"{source}:{current}"
        statuses = runs.get(key, ())
        if any(status in _WAITING for status in statuses):
            continue
        if dg.DagsterRunStatus.SUCCESS in statuses:
            cursor[source] = current
        elif len(statuses) < ATTEMPTS:
            requests.append(
                dg.RunRequest(
                    run_key=f"{key}:{len(statuses) + 1}",
                    run_config={
                        "ops": {"add_raw_columns": {"config": {"source": source}}}
                    },
                    tags={
                        EXCLUSIVE_RESOURCE: resource_tag(source),
                        FINGERPRINT_TAG: key,
                    },
                )
            )
    return Decision(requests, cursor)


@dg.sensor(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
    name=SENSOR_NAME,
    job=job,
    minimum_interval_seconds=30,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description=(
        f"Start {JOB_NAME} for each enabled source whose declared columns "
        "changed since its last successful run, such as after an upgrade."
    ),
)
def after_upgrade(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    config = client_config()
    fingerprints = {
        source: fingerprint(DECLARED[source])
        for source in config.sources.enabled
        if source in DECLARED
    }
    recorded: dict[str, str] = json.loads(context.cursor) if context.cursor else {}
    runs: dict[str, list[dg.DagsterRunStatus]] = {}
    for source, current in fingerprints.items():
        if recorded.get(source) == current:
            continue
        key = f"{source}:{current}"
        found = context.instance.get_runs(
            filters=dg.RunsFilter(job_name=JOB_NAME, tags={FINGERPRINT_TAG: key})
        )
        runs[key] = [run.status for run in found]
    decision = decide(fingerprints, recorded, runs)
    return dg.SensorResult(
        run_requests=decision.requests,
        cursor=json.dumps(decision.cursor, sort_keys=True),
    )


def build_definitions(config: ClientConfig) -> dg.Definitions:
    """The job and sensor register while client.yaml turns on a source
    that declares its columns."""
    if not set(config.sources.enabled) & set(DECLARED):
        return dg.Definitions()
    return dg.Definitions(jobs=[job], sensors=[after_upgrade])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
