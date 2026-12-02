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
is refused. While a ``raw_migrations_run`` for a source is active, the sensor
waits before requesting ``raw_columns_add``, and once a migration succeeds it
requests a fresh check so migrated tables receive declared columns. Both
register while client.yaml turns on a source that declares its columns.
"""

import hashlib
import json
import os
from collections.abc import Collection, Mapping, Sequence

import dagster as dg
from analytics_client_config import migration_fingerprint, renames_for_source
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, WORK_LANE
from dlt.common.schema.typing import TTableSchemaColumns
from pydantic import Field

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.declared_columns import declared
from analytics_ingestion.defs import raw_migrations
from analytics_ingestion.kit.dagster import run_setting
from analytics_ingestion.kit.migrations import PendingMigrationError
from analytics_ingestion.kit.upgrade_sensor import (
    ATTEMPTS,
    Decision,
    Evaluation,
    SensorSpec,
    active_sources,
    evaluate,
)
from analytics_ingestion.kit.upgrade_sensor import decide as upgrade_decide
from analytics_ingestion.source_data import add_declared_columns, resource_tag

JOB_NAME = "raw_columns_add"
SENSOR_NAME = "raw_columns_after_upgrade"
FINGERPRINT_TAG = "analytics/raw-columns-fingerprint"
MAX_SECONDS = 600
SPEC = SensorSpec(JOB_NAME, "add_raw_columns", FINGERPRINT_TAG)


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
    if declared(source) is None:
        raise dg.Failure(f"{source} declares no columns; its loads infer them")
    if not client_config().enabled(source):
        raise dg.Failure(f"client.yaml doesn't turn {source} on")
    wanted = resource_tag(source)
    if context.run.tags.get(EXCLUSIVE_RESOURCE) != wanted:
        raise dg.Failure(
            f"Start the run with the tag {EXCLUSIVE_RESOURCE}={wanted}, so it "
            f"never runs beside a load of {source}"
        )
    try:
        added = add_declared_columns(os.environ, source)
    except PendingMigrationError as error:
        raise dg.Failure(str(error)) from None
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


def decide(
    fingerprints: Mapping[str, str],
    recorded: Mapping[str, str],
    runs: Mapping[str, Sequence[dg.DagsterRunStatus]],
    blocked: Collection[str] = (),
) -> Decision:
    """The runs to ask for and the fingerprints to record, given each enabled
    source's fingerprint, those recorded and the statuses of the runs for
    each ``<source>:<fingerprint>``."""
    return upgrade_decide(SPEC, Evaluation(fingerprints, recorded, runs, blocked))


def _completed_migration_runs(
    instance: dg.DagsterInstance, source: str
) -> tuple[str, ...]:
    records = instance.get_run_records(
        filters=dg.RunsFilter(
            job_name=raw_migrations.JOB_NAME,
            statuses=[dg.DagsterRunStatus.SUCCESS],
        )
    )
    found: list[str] = []
    for record in records:
        run = record.dagster_run
        tag = run.tags.get(raw_migrations.FINGERPRINT_TAG, "")
        if tag.startswith(f"{source}:") or (
            run_setting(run, raw_migrations.SPEC.op_name, "source") == source
        ):
            found.append(run.run_id)
    return tuple(sorted(found))


def _source_fingerprint(
    tables: Mapping[str, TTableSchemaColumns],
    migration_fp: str,
    completed_migrations: Sequence[str],
) -> str:
    base = fingerprint(tables)
    if not migration_fp and not completed_migrations:
        return base
    payload = [base, migration_fp, list(completed_migrations)]
    return hashlib.sha256(json.dumps(payload).encode()).hexdigest()[:16]


def _tick(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    config = client_config()
    fingerprints: dict[str, str] = {}
    for source in config.sources.enabled:
        if (columns := declared(source)) is None:
            continue
        renames = renames_for_source(source, config)
        migration_fp = migration_fingerprint(renames) if renames else ""
        completed = _completed_migration_runs(context.instance, source)
        fingerprints[source] = _source_fingerprint(columns, migration_fp, completed)
    blocked = active_sources(context.instance, raw_migrations.SPEC)
    return evaluate(context, SPEC, fingerprints, blocked=blocked)


after_upgrade = dg.SensorDefinition(
    name=SENSOR_NAME,
    evaluation_fn=_tick,
    job=job,
    minimum_interval_seconds=30,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description=(
        f"Start {JOB_NAME} for each enabled source whose declared columns "
        "changed since its last successful run, such as after an upgrade."
    ),
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    """The job and sensor register while client.yaml turns on a source
    that declares its columns."""
    if not any(declared(source) for source in config.sources.enabled):
        return dg.Definitions()
    return dg.Definitions(jobs=[job], sensors=[after_upgrade])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())


__all__ = [
    "ATTEMPTS",
    "FINGERPRINT_TAG",
    "JOB_NAME",
    "MAX_SECONDS",
    "SENSOR_NAME",
    "SPEC",
    "Decision",
    "RawColumnsConfig",
    "add_raw_columns",
    "after_upgrade",
    "build_definitions",
    "decide",
    "defs",
    "fingerprint",
    "job",
]
