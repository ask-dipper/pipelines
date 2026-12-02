"""Migrate breaking raw schema changes right after an upgrade (ADR 0073).

The ``raw_migrations_after_upgrade`` sensor ships running, ticks every 30
seconds, and starts ``raw_migrations_run`` once per enabled source whose
declared schema renames have not succeeded for the current migration
fingerprint. Each run carries its source's exclusive-resource tag so it never
runs beside that source's load. Both register while client.yaml enables a
source with declared schema renames.
"""

import os
from collections.abc import Mapping, Sequence
from dataclasses import asdict

import dagster as dg
from analytics_client_config import (
    migration_fingerprint,
    renames_for_config,
    renames_for_source,
)
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, WORK_LANE
from pydantic import Field

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.migration_gates import sync_pending_status
from analytics_ingestion.kit.migrations import MigrationConflictError
from analytics_ingestion.kit.runtime import resource_tag
from analytics_ingestion.kit.upgrade_sensor import (
    ATTEMPTS,
    Decision,
    Evaluation,
    SensorSpec,
    evaluate,
)
from analytics_ingestion.kit.upgrade_sensor import decide as upgrade_decide
from analytics_ingestion.source_data import migrate_source

JOB_NAME = "raw_migrations_run"
SENSOR_NAME = "raw_migrations_after_upgrade"
FINGERPRINT_TAG = "analytics/raw-migrations-fingerprint"
MAX_SECONDS = 3600
SPEC = SensorSpec(JOB_NAME, "run_raw_migrations", FINGERPRINT_TAG)
fingerprint = migration_fingerprint


class RawMigrationsConfig(dg.Config):
    """Which source's legacy raw schemas to migrate."""

    source: str = Field(
        description=(
            "The source as client.yaml lists it, such as shopify_orders. "
            "The run needs that source's analytics/exclusive-resource tag."
        )
    )


@dg.op(
    description="Migrate a source's legacy raw schema to its current name.",
    out=dg.Out(dg.Nothing),
)
def run_raw_migrations(
    context: dg.OpExecutionContext, config: RawMigrationsConfig
) -> dg.Output[None]:
    source = config.source
    loaded = client_config()
    if not loaded.enabled(source):
        raise dg.Failure(f"client.yaml does not turn {source} on")
    if not renames_for_source(source, loaded):
        raise dg.Failure(f"{source} declares no raw schema migration")
    wanted = resource_tag(source)
    if context.run.tags.get(EXCLUSIVE_RESOURCE) != wanted:
        raise dg.Failure(
            f"Start the run with the tag {EXCLUSIVE_RESOURCE}={wanted}, so it "
            f"never runs beside a load of {source}"
        )
    try:
        migrated = migrate_source(os.environ, source)
    except MigrationConflictError as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    for item in migrated:
        context.log.info(
            "Migrated %s (%s -> %s, %s tables)",
            item.source,
            item.old_schema,
            item.new_schema,
            len(item.tables_copied),
        )
    if not migrated:
        context.log.info("%s has no unmigrated legacy raw schemas", source)
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(source),
            "migrated": dg.MetadataValue.json([asdict(item) for item in migrated]),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[run_raw_migrations]),
    description=(
        "Migrate one enabled source's legacy raw schema (and local DuckDB file "
        "for a named connection) to its current name. Started by the "
        f"{SENSOR_NAME} sensor."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **WORK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


def decide(
    fingerprints: Mapping[str, str],
    recorded: Mapping[str, str],
    runs: Mapping[str, Sequence[dg.DagsterRunStatus]],
) -> Decision:
    """The runs to ask for and the fingerprints to record."""
    return upgrade_decide(SPEC, Evaluation(fingerprints, recorded, runs))


def _fingerprints(config: ClientConfig) -> dict[str, str]:
    found: dict[str, str] = {}
    for source in config.sources.enabled:
        renames = renames_for_source(source, config)
        if renames:
            found[source] = migration_fingerprint(renames)
    return found


def _tick(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    config = client_config()
    _ = sync_pending_status(os.environ, config)
    return evaluate(context, SPEC, _fingerprints(config))


after_upgrade = dg.SensorDefinition(
    name=SENSOR_NAME,
    evaluation_fn=_tick,
    job=job,
    minimum_interval_seconds=30,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description=(
        f"Start {JOB_NAME} for each enabled source whose declared raw schema "
        "migrations changed since its last successful run, such as after an upgrade."
    ),
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    """Register the job and sensor when client.yaml enables any migration."""
    if not renames_for_config(config):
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
    "RawMigrationsConfig",
    "after_upgrade",
    "build_definitions",
    "decide",
    "defs",
    "fingerprint",
    "job",
    "run_raw_migrations",
]
