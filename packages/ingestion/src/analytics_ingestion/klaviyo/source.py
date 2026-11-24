"""The Klaviyo sweep.

``load`` reads every record of the tables it is asked for, all of
``SWEPT_TABLES`` by default: the entities in ``klaviyo.entities.ENTITIES`` and
the campaign values report. The caller picks the tables; list and segment
membership cost one request per 100 members, so on a large account they take
far longer than the rest, and a consumer may read them less often. Each
entity is one table merged on its Klaviyo id, under its parent's id for
campaign messages and membership. A value that no longer fits its declared
type fails the run.

After an entity's last page, the same load package gets one
``klaviyo_batch_evidence`` row with the run's ``seen_at`` and row count. A
sweep of an entity counts only when that row's ``_dlt_load_id`` is in
``_dlt_loads`` with status 0: a package that failed to load stays pending, and
the next run finishes it before reading. Every row carries the ``_seen_at`` of
the last run that read it, so a row whose ``_seen_at`` is older than its
entity's latest counted sweep is a record Klaviyo no longer returns, such as
a deleted flow or a profile that left a list. Rows are never deleted.

dlt's REST client reads each endpoint, one request after another. One
resource per top-level entity reads its pages and the children they include
(campaign messages) and the children read once per record (membership), then
writes one evidence row per table.
"""

from collections.abc import Collection, Iterator, Mapping
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import uuid4

from dlt.common.schema.typing import TColumnSchema
from dlt.extract.resource import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes, row_counts
from analytics_ingestion.klaviyo.api import (
    DATASET,
    SOURCE,
    Entity,
    Settings,
    Table,
    documents,
    records,
    resource_object,
    rest_client,
    several,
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
    "SWEPT_TABLES",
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


def _children(entity: Entity) -> tuple[Entity, ...]:
    return tuple(
        child
        for child in ENTITIES
        if child.parent is not None and child.parent.table == entity.table
    )


def _params(entity: Entity) -> dict[str, str]:
    """The entity's request, asking for the children its pages include."""
    params = entity.params()
    for child in _children(entity):
        if child.parent is not None and child.parent.include is not None:
            params["include"] = child.parent.include
            params[f"fields[{child.type}]"] = ",".join(f.name for f in child.fields)
    return params


def _included(
    document: Mapping[str, object], children: tuple[Entity, ...]
) -> Iterator[tuple[Entity, dict[str, object]]]:
    """The children one page includes, each under the record that lists it."""
    owner: dict[str, str] = {}
    for item in records(document):
        record = resource_object(item)
        relationships = resource_object(record.get("relationships"))
        for child in children:
            assert child.parent is not None and child.parent.include is not None
            listed = resource_object(relationships.get(child.parent.include))
            for related in records(listed):
                owner[str(resource_object(related).get("id"))] = str(record.get("id"))
    by_type = {child.type: child for child in children}
    for item in records(document, "included"):
        found = resource_object(item)
        child = by_type.get(str(found.get("type")))
        if child is not None:
            yield child, child.row(item, owner.get(str(found.get("id"))))


def _rows(
    client: RESTClient, entity: Entity, children: tuple[Entity, ...]
) -> Iterator[tuple[Entity, dict[str, object]]]:
    """Every row of ``entity`` and of ``children``, each with its table:
    children its pages include, then children read once per record."""
    included = tuple(c for c in children if c.parent and c.parent.include)
    parents: list[str] = []
    for document in documents(client, entity.path, _params(entity)):
        for item in records(document):
            row = entity.row(item)
            parents.append(str(row[entity.id_column]))
            yield entity, row
        yield from _included(document, included)
    for child in (c for c in children if c not in included):
        for parent_id in parents:
            for document in documents(client, child.under(parent_id), _params(child)):
                for item in records(document):
                    yield child, child.row(item, parent_id)


def _hints(entity: Entity) -> Table:
    return Table(
        entity.table,
        tuple(entity.columns(SEEN_AT)),
        entity.key,
        entity.description,
    )


def _sweep(
    entity: Entity, client: RESTClient, run: KlaviyoRun, selected: AbstractSet[str]
) -> DltResource | None:
    """The ``selected`` tables among one top-level entity and its children:
    their rows, then one evidence row per table; None if none is selected."""
    children = tuple(c for c in _children(entity) if c.table in selected)
    tables = (*((entity,) if entity.table in selected else ()), *children)
    if not tables:
        return None
    names = {table.table for table in tables}
    evidence = Table(
        EVIDENCE_TABLE, EVIDENCE_COLUMNS, (), EVIDENCE_DESCRIPTION, "append"
    )

    def read() -> Iterator[object]:
        counts = dict.fromkeys(names, 0)
        for table, row in _rows(client, entity, children):
            if table.table in names:
                counts[table.table] += 1
                yield _hints(table).mark({**row, "_seen_at": run.seen_at})
        for table, count in counts.items():
            yield evidence.mark(
                {
                    "run_id": run.run_id,
                    "entity": table,
                    "seen_at": run.seen_at,
                    "row_count": count,
                }
            )

    return several(entity.table, tuple(_hints(t) for t in tables), read)


SWEPT_TABLES = (*(entity.table for entity in ENTITIES), CAMPAIGN_VALUES.name)


def load(
    env: Mapping[str, str],
    run: KlaviyoRun | None = None,
    tables: Collection[str] = SWEPT_TABLES,
) -> Metadata:
    """Sweep ``tables``, every one by default; settings and unknown tables
    fail before any request. Tests supply ``run``; otherwise the sweep starts
    now with a new run ID."""
    unknown = set(tables) - set(SWEPT_TABLES)
    if unknown:
        raise ValueError(f"Klaviyo has no swept tables {sorted(unknown)}")
    run = run or KlaviyoRun.now()
    destination = target(env, SOURCE)
    settings = Settings.read(env)
    client = rest_client(settings.api_key)
    writes = open_writes(destination.source_pipeline(DATASET))
    selected = set(tables)
    resources = [
        found
        for entity in ENTITIES
        if entity.parent is None
        and (found := _sweep(entity, client, run, selected)) is not None
    ]
    metric = None
    if CAMPAIGN_VALUES.name in selected:
        metric = conversion_metric(client, settings)
        resources.append(campaign_values(client, metric, run.seen_at))
    info = writes.run(resources)
    if selected == set(SWEPT_TABLES):
        # Every table was read in full, so raw is as complete as the instant
        # the sweep started. A partial sweep claims nothing.
        coverage.publish(writes.pipeline, SOURCE, run.seen_at)
    counts = row_counts(writes.pipeline)
    return {
        "run_id": run.run_id,
        "seen_at": run.seen_at.isoformat(),
        **({} if metric is None else {"conversion_metric_id": metric}),
        **{
            f"{table}_rows": counts.get(table, 0)
            for table in SWEPT_TABLES
            if table in selected
        },
        "load_ids": list(info.loads_ids),
    }
