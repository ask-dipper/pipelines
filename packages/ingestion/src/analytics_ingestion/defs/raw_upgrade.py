"""Bring a source's raw data up to a new release, right after it starts
(ADR 0074), or say what doing so would change (ADR 0075).

A release can rename a source's raw schema (ADR 0073) and can declare a raw
column the source's tables don't have yet (ADR 0066). ``raw_upgrade`` does
both for one enabled source, in that order: it migrates the legacy raw
schemas the source declares (``source_data.migrate_source``), then adds the
declared columns its existing raw tables lack, nullable, without loading
rows (``source_data.add_declared_columns``). A source that declares only one
of the two gets that one.

The ``raw_upgrade_after_release`` sensor starts it. It records, per enabled
source, a fingerprint of the renames and columns the source declares once a
run for that fingerprint succeeded, so it asks again only when a release
changes them or a source is turned on. A failed run is asked for again, up
to ``ATTEMPTS`` runs per fingerprint. Each run carries its source's
exclusive-resource tag, so it never runs beside that source's load; a run
started without that tag is refused. So is a run whose fingerprint tag no
longer matches what the source declares, such as one queued before
client.yaml changed: its success would be recorded for work it didn't do.
Each tick also publishes which sources have pending legacy load packages
(``kit.migration_gates``). Both register
while client.yaml turns on a source that declares a rename or its columns.

A person, or a tool such as Dipper, starts the job too. With ``mode``
``preview`` it changes nothing and reports the plan
(``source_data.plan_upgrade``): what each declared rename would do and which
columns would be added. A source that loaded under both its legacy and its
current schema is a conflict no run settles by itself; ``on_conflict``
``keep_legacy`` settles it by dropping the current schema and migrating the
legacy one in its place.
"""

import hashlib
import json
import os
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Literal

import dagster as dg
from analytics_client_config import migration_fingerprint, renames_for_source
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE
from pydantic import Field

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.declared_columns import declared
from analytics_ingestion.defs.source_drop import wipe
from analytics_ingestion.kit.dagster import ACTIVE
from analytics_ingestion.kit.migration_gates import sync_pending_status
from analytics_ingestion.kit.migrations import (
    MigrationConflictError,
    MigrationResult,
)
from analytics_ingestion.kit.runtime import resource_tag
from analytics_ingestion.registry import Declared
from analytics_ingestion.source_data import (
    add_declared_columns,
    conflicted,
    migrate_source,
    owned,
    plan_upgrade,
)

JOB_NAME = "raw_upgrade"
OP_NAME = "upgrade_raw"
SENSOR_NAME = "raw_upgrade_after_release"
FINGERPRINT_TAG = "analytics/raw-upgrade-fingerprint"
# A migration copies every table of a legacy schema.
MAX_SECONDS = 3600
ATTEMPTS = 3
# What a run reports, by mode.
METADATA = {
    "apply": ("source", "mode", "migrated", "added"),
    "preview": ("source", "mode", "plan"),
}


class RawUpgradeConfig(dg.Config):
    """Which source's raw data to bring up to this release."""

    source: str = Field(
        description=(
            "The source as client.yaml lists it, such as shopify_orders. "
            "The run needs that source's analytics/exclusive-resource tag."
        )
    )
    mode: Literal["apply", "preview"] = Field(
        default="apply",
        description=(
            "apply changes the raw data. preview changes nothing and reports "
            "what apply would do: each legacy schema it would migrate, "
            "resume, or refuse and why, with row counts by table, and the "
            "columns it would add."
        ),
    )
    on_conflict: Literal["refuse", "keep_legacy"] = Field(
        default="refuse",
        description=(
            "What apply does when the source has tables under both a legacy "
            "schema and its current one. refuse fails the run and changes "
            "nothing. keep_legacy drops the current schema, with every row "
            "loaded into it, and moves the legacy schema's tables to its "
            "name. It also forgets the source's coverage and which days it "
            "loaded: start a history load for the days loaded into it."
        ),
    )


def columns_fingerprint(tables: Declared) -> str:
    """What decides the columns an upgrade adds for a source."""
    shape = sorted(
        (table, name, hint.get("data_type"), hint.get("precision"), hint.get("scale"))
        for table, hints in tables.items()
        for name, hint in hints.items()
    )
    return hashlib.sha256(json.dumps(shape).encode()).hexdigest()[:16]


def fingerprint(config: ClientConfig, source: str) -> str | None:
    """What decides what an upgrade of ``source`` does: the renames and the
    columns it declares. None for a source that declares neither."""
    renames = renames_for_source(source, config)
    columns = declared(source)
    if not renames and columns is None:
        return None
    parts = [
        migration_fingerprint(renames) if renames else "",
        "" if columns is None else columns_fingerprint(columns),
    ]
    return hashlib.sha256(json.dumps(parts).encode()).hexdigest()[:16]


def refusal(config: ClientConfig, source: str, tags: Mapping[str, str]) -> str | None:
    """Why a run with ``tags`` may not upgrade ``source``, or None when it may."""
    if not config.enabled(source):
        return f"client.yaml doesn't turn {source} on"
    current = fingerprint(config, source)
    if current is None:
        return (
            f"{source} declares no raw schema migration and no columns; "
            "it has nothing to upgrade"
        )
    wanted = resource_tag(source)
    if tags.get(EXCLUSIVE_RESOURCE) != wanted:
        return (
            f"Start the run with the tag {EXCLUSIVE_RESOURCE}={wanted}, so it "
            f"never runs beside a load of {source}"
        )
    # A success is recorded under the fingerprint the sensor asked with, so
    # the run must do what that fingerprint stands for.
    asked = tags.get(FINGERPRINT_TAG)
    if asked is not None and asked != f"{source}:{current}":
        return (
            f"What {source} declares changed since this run was asked for; "
            f"{SENSOR_NAME} asks again for what it declares now"
        )
    return None


def _preview(context: dg.OpExecutionContext, source: str) -> dg.Output[None]:
    plan = plan_upgrade(os.environ, source)
    for item in plan.migrations:
        context.log.info(
            "%s -> %s: %s%s",
            item.old_schema,
            item.new_schema,
            item.action,
            f" ({item.reason})" if item.reason else "",
        )
    for table, names in plan.add.items():
        context.log.info("Would add to %s: %s", table, ", ".join(names))
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(source),
            "mode": dg.MetadataValue.text("preview"),
            "plan": dg.MetadataValue.json(asdict(plan)),
        },
    )


def _log(
    context: dg.OpExecutionContext,
    source: str,
    migrated: Sequence[MigrationResult],
    added: Mapping[str, Sequence[str]],
) -> None:
    for item in migrated:
        if item.replaced:
            context.log.warning(
                "Dropped %s to keep the legacy copy: %s rows in %s tables. "
                "Load again the days that were loaded into it.",
                item.new_schema,
                sum(item.replaced.values()),
                len(item.replaced),
            )
        context.log.info(
            "Migrated %s (%s -> %s, %s tables)",
            item.source,
            item.old_schema,
            item.new_schema,
            len(item.tables_copied),
        )
    for table, names in added.items():
        context.log.info("Added to %s: %s", table, ", ".join(names))
    if not migrated and not added:
        context.log.info("%s's raw data is already at this release", source)


@dg.op(
    name=OP_NAME,
    description=(
        "Migrate a source's legacy raw schemas, then add the declared "
        "columns its raw tables lack; or report what doing so would change."
    ),
    out=dg.Out(dg.Nothing),
)
def upgrade_raw(
    context: dg.OpExecutionContext, config: RawUpgradeConfig
) -> dg.Output[None]:
    source = config.source
    loaded = client_config()
    if (why := refusal(loaded, source, context.run.tags)) is not None:
        raise dg.Failure(why, allow_retries=False)
    if config.mode == "preview":
        return _preview(context, source)
    # The order matters: columns go on the tables the migration moved.
    migrated: list[MigrationResult] = []
    if renames_for_source(source, loaded):
        keep = config.on_conflict == "keep_legacy"
        what = owned(os.environ, source)
        if keep and what is not None and conflicted(os.environ, source):
            # The dropped copy's days are no longer loaded, so a catch-up
            # must not count them. Before the migration: a retry after it
            # would find no conflict left to tell it to.
            forgotten = wipe(context.instance, what)
            context.log.warning(
                "Forgot %s's coverage and the loads of %d assets. Start a "
                "history load for the days loaded into its current schema.",
                source,
                len(forgotten),
            )
        try:
            migrated = migrate_source(os.environ, source, replace_current=keep)
        except MigrationConflictError as error:
            raise dg.Failure(str(error), allow_retries=False) from None
    added: dict[str, list[str]] = {}
    if declared(source) is not None:
        added = add_declared_columns(os.environ, source)
    _log(context, source, migrated, added)
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(source),
            "mode": dg.MetadataValue.text("apply"),
            "migrated": dg.MetadataValue.json([asdict(item) for item in migrated]),
            "added": dg.MetadataValue.json(added),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[upgrade_raw]),
    description=(
        "Bring one enabled source's raw data up to this release: migrate its "
        "legacy raw schemas (and local DuckDB file for a named connection) to "
        "their current names, then add to its existing raw tables the "
        "declared columns they lack, nullable, so dbt can read them before "
        "the source's next load. Creates no table and loads no rows. Started "
        f"by the {SENSOR_NAME} sensor after an upgrade. Start it with mode "
        "preview to see what it would do, or with on_conflict keep_legacy to "
        "settle a source that has data under both a legacy and its current "
        "schema. The run needs the source's analytics/exclusive-resource tag."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **STARTABLE,
        **WORK_LANE,
        "dagster/max_retries": "0",
        "dagster/max_runtime": str(MAX_SECONDS),
    },
)


@dataclass(frozen=True)
class Decision:
    """Run requests to issue and source fingerprints to save in the cursor."""

    requests: list[dg.RunRequest]
    cursor: dict[str, str]


def decide(
    fingerprints: Mapping[str, str],
    recorded: Mapping[str, str],
    runs: Mapping[str, Sequence[dg.DagsterRunStatus]],
) -> Decision:
    """The runs to ask for and the fingerprints to record, given each
    upgradable source's fingerprint, those recorded and the statuses of the
    runs for each ``<source>:<fingerprint>``."""
    cursor = {s: f for s, f in recorded.items() if s in fingerprints}
    requests: list[dg.RunRequest] = []
    for source, current in sorted(fingerprints.items()):
        if recorded.get(source) == current:
            continue
        key = f"{source}:{current}"
        statuses = runs.get(key, ())
        if any(status in ACTIVE for status in statuses):
            continue
        if dg.DagsterRunStatus.SUCCESS in statuses:
            cursor[source] = current
        elif len(statuses) < ATTEMPTS:
            requests.append(
                dg.RunRequest(
                    run_key=f"{key}:{len(statuses) + 1}",
                    run_config={"ops": {OP_NAME: {"config": {"source": source}}}},
                    tags={
                        EXCLUSIVE_RESOURCE: resource_tag(source),
                        FINGERPRINT_TAG: key,
                    },
                )
            )
    return Decision(requests, cursor)


def fingerprints(config: ClientConfig) -> dict[str, str]:
    """Each enabled source that has something to upgrade, with its fingerprint."""
    found = {source: fingerprint(config, source) for source in config.sources.enabled}
    return {source: value for source, value in found.items() if value is not None}


def _tick(context: dg.SensorEvaluationContext) -> dg.SensorResult:
    config = client_config()
    _ = sync_pending_status(os.environ, config)
    current = fingerprints(config)
    recorded: dict[str, str] = json.loads(context.cursor) if context.cursor else {}
    runs: dict[str, list[dg.DagsterRunStatus]] = {}
    for source, value in current.items():
        if recorded.get(source) == value:
            continue
        key = f"{source}:{value}"
        found = context.instance.get_runs(
            filters=dg.RunsFilter(job_name=JOB_NAME, tags={FINGERPRINT_TAG: key})
        )
        runs[key] = [run.status for run in found]
    decision = decide(current, recorded, runs)
    return dg.SensorResult(
        run_requests=decision.requests,
        cursor=json.dumps(decision.cursor, sort_keys=True),
    )


after_release = dg.SensorDefinition(
    name=SENSOR_NAME,
    evaluation_fn=_tick,
    job=job,
    minimum_interval_seconds=30,
    default_status=dg.DefaultSensorStatus.RUNNING,
    description=(
        f"Start {JOB_NAME} for each enabled source whose declared raw schema "
        "migrations or columns changed since its last successful run, such "
        "as after an upgrade."
    ),
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    """The job and sensor register while client.yaml turns on a source that
    declares a rename or its columns."""
    if not fingerprints(config):
        return dg.Definitions()
    return dg.Definitions(jobs=[job], sensors=[after_release])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
