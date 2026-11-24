"""The Klaviyo sweep, through dlt's declarative REST API source (ADR 0017).

A sweep reads every record of every entity in ``klaviyo.entities.ENTITIES``,
including list and segment membership, and the campaign values report.
Each entity is one table merged on its Klaviyo id, under its parent's id for
an entity read once per parent record (campaign messages, flow actions, flow
messages and membership). A value that no longer fits its declared type
fails the run.

After an entity's last page, the same load package gets one
``klaviyo_batch_evidence`` row with the run's ``seen_at`` and row count. A
sweep of an entity counts only when that row's ``_dlt_load_id`` is in
``_dlt_loads`` with status 0: a package that failed to load stays pending, and
the next run finishes it before reading. Every row carries the ``_seen_at`` of
the last run that read it, so a row whose ``_seen_at`` is older than its
entity's latest counted sweep is a record Klaviyo no longer returns, such as
a deleted flow or a profile that left a list. Rows are never deleted.

``rest_api_resources`` reads each endpoint, and a child entity's endpoint
reads its parent's again. A thin resource per entity re-yields its rows with
the table's hints and then writes the evidence row, which the declarative
source cannot do.
"""

from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

import dlt
from dlt.common.schema.typing import TColumnSchema
from dlt.extract.resource import DltResource
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes, row_counts
from analytics_ingestion.klaviyo.api import (
    CONTRACT,
    DATASET,
    SOURCE,
    Entity,
    Settings,
    client,
    items,
)
from analytics_ingestion.klaviyo.entities import ENTITIES
from analytics_ingestion.klaviyo.reports import (
    CAMPAIGN_VALUES,
    campaign_values,
    conversion_metric,
)

__all__ = [
    "DATASET",
    "DATASET_DESCRIPTION",
    "ENTITIES",
    "EVIDENCE_COLUMNS",
    "EVIDENCE_TABLE",
    "SEEN_AT",
    "SOURCE",
    "KlaviyoRun",
    "load",
]

EVIDENCE_TABLE = "klaviyo_batch_evidence"
DATASET_DESCRIPTION = (
    "Raw Klaviyo records as the REST API returned them: definitions and "
    "membership merged on Klaviyo id with one evidence row per entity for every "
    "completed read, plus events, profiles and performance reports."
)
SEEN_AT: TColumnSchema = {
    "name": "_seen_at",
    "data_type": "timestamp",
    "nullable": False,
    "description": (
        "Start of the last run that read this record. Older than the entity's "
        "latest sweep in klaviyo_batch_evidence means Klaviyo no longer returns it."
    ),
}
EVIDENCE_COLUMNS: tuple[TColumnSchema, ...] = (
    {"name": "run_id", "data_type": "text", "nullable": False,
     "description": "Load run that read every record of the entity."},
    {"name": "entity", "data_type": "text", "nullable": False,
     "description": "Table the read loaded, such as metrics."},
    {"name": "seen_at", "data_type": "timestamp", "nullable": False,
     "description": "Run start; the _seen_at of every row this read loaded."},
    {"name": "row_count", "data_type": "bigint", "nullable": False,
     "description": "Records the read returned."},
)  # fmt: skip
EVIDENCE_DESCRIPTION = (
    "One row per entity per completed read, in the same load package as its rows."
)


@dataclass(frozen=True)
class KlaviyoRun:
    """One sweep: its identity and start, the ``_seen_at`` of every row."""

    run_id: str
    seen_at: datetime

    @classmethod
    def now(cls) -> "KlaviyoRun":
        return cls(uuid4().hex, datetime.now(UTC).replace(microsecond=0))


def _resource(entity: Entity, run: KlaviyoRun) -> EndpointResource:
    resource: EndpointResource = {
        "name": entity.table,
        "endpoint": {"path": entity.endpoint_path(), "params": entity.params()},
        "processing_steps": [{"map": entity.shape({"_seen_at": run.seen_at})}],
    }
    if entity.parent is not None:
        resource["include_from_parent"] = ["id"]
    return resource


def _endpoints(key: str, run: KlaviyoRun) -> list[DltResource]:
    """One declarative resource per entity, in ``ENTITIES`` order; each yields
    the entity's rows, already shaped."""
    config: RESTAPIConfig = {
        "client": client(key),
        "resource_defaults": {"endpoint": {"data_selector": "data"}},
        "resources": [_resource(entity, run) for entity in ENTITIES],
    }
    found = {resource.name: resource for resource in rest_api_resources(config)}
    return [found[entity.table] for entity in ENTITIES]


def _read(entity: Entity, endpoint: DltResource, run: KlaviyoRun) -> DltResource:
    hints = dlt.mark.make_hints(
        table_name=entity.table,
        primary_key=list(entity.key),
        write_disposition="merge",
        columns=entity.columns(SEEN_AT),
        additional_table_hints={"description": entity.description},
    )
    evidence = dlt.mark.make_hints(
        table_name=EVIDENCE_TABLE,
        write_disposition="append",
        columns=list(EVIDENCE_COLUMNS),
        additional_table_hints={"description": EVIDENCE_DESCRIPTION},
    )

    # The resource has no hints of its own: each table carries its own variant,
    # so the evidence row does not inherit the entity's merge key.
    @dlt.resource(name=entity.table, schema_contract=CONTRACT)
    def read() -> Iterator[object]:
        yield dlt.mark.with_hints(
            dlt.mark.materialize_table_schema(), hints, create_table_variant=True
        )
        count = 0
        for row in items(endpoint):
            count += 1
            yield dlt.mark.with_table_name(row, entity.table)
        yield dlt.mark.with_hints(
            {
                "run_id": run.run_id,
                "entity": entity.table,
                "seen_at": run.seen_at,
                "row_count": count,
            },
            evidence,
            create_table_variant=True,
        )

    return read()


def load(env: Mapping[str, str], run: KlaviyoRun | None = None) -> Metadata:
    """Sweep every entity and the campaign values report; settings fail
    before any request. Tests supply ``run``; otherwise the sweep starts now
    with a new run ID."""
    run = run or KlaviyoRun.now()
    destination = target(env, SOURCE)
    settings = Settings.read(env)
    endpoints = _endpoints(settings.api_key, run)
    writes = open_writes(destination.source_pipeline(DATASET))
    metric = conversion_metric(settings)
    info = writes.run(
        [
            *(
                _read(entity, endpoint, run)
                for entity, endpoint in zip(ENTITIES, endpoints, strict=True)
            ),
            campaign_values(settings.api_key, metric, run.seen_at),
        ]
    )
    # Every run reads every entity in full, so raw is as complete as the
    # instant the sweep started.
    coverage.publish(writes.pipeline, SOURCE, run.seen_at)
    counts = row_counts(writes.pipeline)
    tables = [*(entity.table for entity in ENTITIES), CAMPAIGN_VALUES.name]
    return {
        "run_id": run.run_id,
        "seen_at": run.seen_at.isoformat(),
        "conversion_metric_id": metric,
        **{f"{table}_rows": counts.get(table, 0) for table in tables},
        "load_ids": list(info.loads_ids),
    }
