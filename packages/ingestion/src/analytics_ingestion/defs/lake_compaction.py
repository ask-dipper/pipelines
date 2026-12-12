"""Compact each DuckLake source's raw schemas nightly without racing loads
(ADR 0090).

On a DuckLake client in development or production, ``lake_compaction`` compacts
one source's raw datasets while holding that source's
``analytics/exclusive-resource`` tag, so a load of the same source waits rather
than colliding on a table rewrite. ``lake_compaction_schedule`` queues one run
per idle enabled source or pipe every night after ``lake_maintenance``.
"""

import os
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass

import dagster as dg
from analytics_client_config import ClientConfig, load, raw_dataset_name
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, WORK_LANE
from pydantic import Field

from analytics_ingestion.client import client_config
from analytics_ingestion.client_pipes.load import dataset_name as pipe_dataset
from analytics_ingestion.defs.lake_maintenance import LAKE_ENVIRONMENTS
from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    NIGHTLY_HOUR,
    cron,
    hold,
    holder,
    tick,
)
from analytics_ingestion.kit.lake_compaction import compact
from analytics_ingestion.kit.runtime import pipe_resource_tag, resource_tag, target

JOB_NAME = "lake_compaction"
SCHEDULE_NAME = f"{JOB_NAME}_schedule"
MAX_SECONDS = 2 * 60 * 60


class CompactConfig(dg.Config):
    """Which enabled source or pipe to compact."""

    source: str = Field(
        description=(
            "The source's name as client.yaml lists it, such as shopify_orders "
            "or veracore.<connection>, or a client pipe's name."
        )
    )


@dataclass(frozen=True)
class _Target:
    source: str
    resource: str
    schemas: tuple[str, ...]


def _dataset_pair(dataset: str) -> tuple[str, str]:
    return (dataset, f"{dataset}_staging")


def _targets(config: ClientConfig) -> list[_Target]:
    found = [
        _Target(name, resource_tag(name), _dataset_pair(raw_dataset_name(name)))
        for name in config.sources.enabled
    ]
    found.extend(
        _Target(name, pipe_resource_tag(name), _dataset_pair(pipe_dataset(name)))
        for name in config.pipes
    )
    return found


def _resolve(config: ClientConfig, source: str) -> _Target:
    for item in _targets(config):
        if item.source == source:
            return item
    raise dg.Failure(
        f"{source!r} is not an enabled source or pipe in client.yaml.",
        allow_retries=False,
    )


@dg.op(
    description=(
        "Flush inlined data, rewrite delete files, and merge adjacent Parquet "
        "files for one source's raw schemas."
    ),
    out=dg.Out(dg.Nothing),
)
def compact_source(
    context: dg.OpExecutionContext, config: CompactConfig
) -> dg.Output[None]:
    fresh = load(os.environ)
    if fresh.ducklake is None:
        raise dg.Failure("client.yaml no longer names a DuckLake warehouse")
    item = _resolve(fresh, config.source)
    hold(context, item.resource, item.source)
    lake = target(os.environ, JOB_NAME)
    done = compact(lake.destination(), item.schemas)
    context.log.info(
        "Compacted %s (%s): flushed %d, rewrote %d, merged %d",
        item.source,
        ", ".join(item.schemas),
        done.flushed,
        done.rewritten,
        done.merged,
    )
    return dg.Output(
        None,
        metadata={
            "source": dg.MetadataValue.text(item.source),
            "flushed": dg.MetadataValue.int(done.flushed),
            "rewritten": dg.MetadataValue.int(done.rewritten),
            "merged": dg.MetadataValue.int(done.merged),
        },
    )


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[compact_source]),
    description=(
        "Compact one source's DuckLake raw schemas while holding that source's "
        "exclusive-resource tag so loads never race a rewrite."
    ),
    executor_def=dg.in_process_executor,
    tags={
        **WORK_LANE,
        "dagster/max_runtime": str(MAX_SECONDS),
        "dagster/retry_on_asset_or_op_failure": "false",
    },
)


def _schedule_fn(
    config: ClientConfig,
) -> Callable[[dg.ScheduleEvaluationContext], Iterator[dg.RunRequest | dg.SkipReason]]:
    targets = _targets(config)

    def evaluate(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        at = tick(context)
        emitted = 0
        for item in targets:
            if holder(context.instance, item.resource) is not None:
                continue
            emitted += 1
            yield dg.RunRequest(
                run_key=f"{JOB_NAME}:{item.source}:{at.isoformat()}",
                run_config={
                    "ops": {"compact_source": {"config": {"source": item.source}}}
                },
                tags={EXCLUSIVE_RESOURCE: item.resource, **BACKGROUND_PRIORITY},
            )
        if emitted == 0:
            yield dg.SkipReason("No idle sources to compact")

    return evaluate


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    """The compaction job and its nightly schedule, on a DuckLake client only."""
    if config.ducklake is None or env.get("ANALYTICS_ENVIRONMENT") not in (
        LAKE_ENVIRONMENTS
    ):
        return dg.Definitions()
    schedule = dg.ScheduleDefinition(
        name=SCHEDULE_NAME,
        job=job,
        description=(
            "Nightly: compact each idle source's DuckLake raw schemas under "
            "that source's exclusive-resource tag."
        ),
        cron_schedule=cron("daily", SCHEDULE_NAME, NIGHTLY_HOUR + 1),
        execution_timezone=config.reporting_time_zone,
        execution_fn=_schedule_fn(config),
        default_status=dg.DefaultScheduleStatus.RUNNING,
    )
    return dg.Definitions(jobs=[job], schedules=[schedule])


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
