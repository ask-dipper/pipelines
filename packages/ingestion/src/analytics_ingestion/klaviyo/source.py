"""Klaviyo through dlt's declarative REST API source (ADR 0017).

Contract: Klaviyo's JSON:API endpoints at revision ``2026-10-15``, read with a
private API key. Each entity is one table merged on Klaviyo ``id``. Requests
name the declared fields (``fields[<type>]``) and rows keep only those, so a
new Klaviyo field is ignored until it is declared. A value that no longer fits
its declared type fails the run.

A sweep reads every record of every entity. After an entity's last page, the
same load package gets one ``klaviyo_batch_evidence`` row with the run's
``seen_at`` and row count. A sweep of an entity counts only when that row's
``_dlt_load_id`` is in ``_dlt_loads`` with status 0: a package that failed to
load stays pending, and the next run finishes it before reading. Every row
carries the ``_seen_at`` of the last run that read it, so a row whose
``_seen_at`` is older than its entity's latest counted sweep is a record
Klaviyo no longer returns. Rows are never deleted.

``rest_api_resources`` reads each endpoint: it follows ``links.next`` and
retries rate limits and server errors, honouring ``Retry-After``. A thin
resource per entity re-yields its rows with the table's hints and then writes
the evidence row, which the declarative source cannot do.
"""

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast
from uuid import uuid4

import dlt
from dlt.common.data_types.typing import TDataType
from dlt.common.schema.typing import TColumnSchema, TSchemaContract
from dlt.extract.resource import DltResource
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import read_settings, target, text
from analytics_ingestion.kit.writes import open_writes

SOURCE = "klaviyo"
DATASET = "raw_klaviyo"
REVISION = "2026-10-15"
BASE_URL = "https://a.klaviyo.com/api/"
EVIDENCE_TABLE = "klaviyo_batch_evidence"
DATASET_DESCRIPTION = (
    "Raw Klaviyo records as the REST API returned them, merged on Klaviyo id, "
    "with one evidence row per entity for every completed read."
)
CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "freeze",
    "data_type": "freeze",
}


@dataclass(frozen=True)
class Field:
    """A declared attribute: requested by name and kept as one column."""

    name: str
    data_type: TDataType
    description: str


@dataclass(frozen=True)
class Relationship:
    """A to-one relationship kept as the related record's id."""

    column: str
    name: str
    type: str
    description: str


@dataclass(frozen=True)
class Entity:
    """One Klaviyo list endpoint and the table it loads."""

    table: str
    path: str
    # The JSON:API resource type, which names the sparse fieldset.
    type: str
    description: str
    fields: tuple[Field, ...]
    relationships: tuple[Relationship, ...] = ()

    def params(self) -> dict[str, str]:
        params = {f"fields[{self.type}]": ",".join(f.name for f in self.fields)}
        if self.relationships:
            params["include"] = ",".join(r.name for r in self.relationships)
            for relationship in self.relationships:
                params[f"fields[{relationship.type}]"] = "id"
        return params

    def columns(self) -> list[TColumnSchema]:
        return [
            {
                "name": "id",
                "data_type": "text",
                "nullable": False,
                "primary_key": True,
                "description": f"Klaviyo {self.type} id; merge key.",
            },
            *(
                {"name": f.name, "data_type": f.data_type, "description": f.description}
                for f in self.fields
            ),
            *(
                {"name": r.column, "data_type": "text", "description": r.description}
                for r in self.relationships
            ),
            SEEN_AT,
        ]

    def shape(self, seen_at: datetime) -> Callable[[object], dict[str, object]]:
        """A dlt map step: one argument, since dlt passes ``meta`` to two."""
        return lambda item: self.row(item, seen_at)

    def row(self, item: object, seen_at: datetime) -> dict[str, object]:
        """The declared fields of one JSON:API resource object."""
        record = _object(item)
        identity = record.get("id")
        if not isinstance(identity, str) or not identity:
            raise ValueError(f"Klaviyo {self.path} returned a record without an id")
        attributes = _object(record.get("attributes"))
        relationships = _object(record.get("relationships"))
        row: dict[str, object] = {"id": identity}
        for field in self.fields:
            row[field.name] = attributes.get(field.name)
        for relationship in self.relationships:
            data = _object(relationships.get(relationship.name)).get("data")
            row[relationship.column] = _object(data).get("id") if data else None
        row["_seen_at"] = seen_at
        return row


def _object(value: object) -> dict[str, object]:
    if value is None:
        return {}
    found = json_object(value)
    if found is None:
        raise ValueError("Klaviyo returned a malformed record")
    return found


SEEN_AT: TColumnSchema = {
    "name": "_seen_at",
    "data_type": "timestamp",
    "nullable": False,
    "description": (
        "Start of the last run that read this record. Older than the entity's "
        "latest sweep in klaviyo_batch_evidence means Klaviyo no longer returns it."
    ),
}
CREATED = Field("created", "timestamp", "When the record was created in Klaviyo.")
UPDATED = Field("updated", "timestamp", "When Klaviyo last updated the record.")

ENTITIES: tuple[Entity, ...] = (
    Entity(
        table="account",
        path="accounts",
        type="account",
        description="The Klaviyo account the API key belongs to.",
        fields=(
            Field("test_account", "bool", "Whether this is a Klaviyo test account."),
            Field(
                "contact_information",
                "json",
                "Sender name and email, organization name, street address and "
                "website, as Klaviyo returns them.",
            ),
            Field("industry", "text", "Industry the business selected in Klaviyo."),
            Field(
                "timezone",
                "text",
                "IANA time zone Klaviyo uses to display the account's dates.",
            ),
            Field(
                "preferred_currency",
                "text",
                "Currency of the account's currency-based metrics.",
            ),
            Field(
                "public_api_key",
                "text",
                "Public key (site id) for client-side calls; not a secret.",
            ),
            Field("locale", "text", "Locale for the account's region and language."),
        ),
    ),
    Entity(
        table="metrics",
        path="metrics",
        type="metric",
        description="Event types (metrics), such as Opened Email or Placed Order.",
        fields=(
            Field("name", "text", "Metric name, such as Opened Email."),
            CREATED,
            UPDATED,
            Field(
                "integration",
                "json",
                "The integration that sends the metric's events, such as Shopify "
                "or Klaviyo itself; null for custom API metrics.",
            ),
        ),
    ),
    Entity(
        table="custom_metrics",
        path="custom-metrics",
        type="custom-metric",
        description="Custom metrics: named combinations of metrics.",
        fields=(
            Field("name", "text", "Custom metric name, unique in the account."),
            CREATED,
            UPDATED,
            Field(
                "definition",
                "json",
                "Aggregation method and metric groups, with their metric ids and "
                "filters.",
            ),
        ),
    ),
    Entity(
        table="mapped_metrics",
        path="mapped-metrics",
        type="mapped-metric",
        description=(
            "Klaviyo's built-in metric roles, such as revenue, and the metric or "
            "custom metric mapped to each."
        ),
        fields=(Field("updated", "timestamp", "When the mapping last changed."),),
        relationships=(
            Relationship(
                "metric_id", "metric", "metric", "Mapped metric id; null if none."
            ),
            Relationship(
                "custom_metric_id",
                "custom-metric",
                "custom-metric",
                "Mapped custom metric id; null if none.",
            ),
        ),
    ),
)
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


def api_key(settings: Mapping[str, object]) -> str:
    key = text(settings, SOURCE, "api_key")
    if not key.startswith("pk_"):
        raise ValueError(f"{SOURCE}.json api_key must be a private API key (pk_...)")
    return key


def _endpoints(key: str, run: KlaviyoRun) -> list[DltResource]:
    """One declarative resource per entity, in ``ENTITIES`` order; each yields
    the entity's rows, already shaped."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "headers": {"revision": REVISION, "accept": "application/vnd.api+json"},
            "auth": APIKeyAuth(
                name="Authorization",
                api_key=f"Klaviyo-API-Key {key}",
                location="header",
            ),
            "paginator": JSONLinkPaginator(next_url_path="links.next"),
        },
        "resource_defaults": {"endpoint": {"data_selector": "data"}},
        "resources": [
            {
                "name": entity.table,
                "endpoint": {"path": entity.path, "params": entity.params()},
                "processing_steps": [{"map": entity.shape(run.seen_at)}],
            }
            for entity in ENTITIES
        ],
    }
    return rest_api_resources(config)


def _read(
    entity: Entity, endpoint: DltResource, run: KlaviyoRun, counts: dict[str, int]
) -> DltResource:
    hints = dlt.mark.make_hints(
        table_name=entity.table,
        primary_key="id",
        write_disposition="merge",
        columns=entity.columns(),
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
        for row in cast(Iterator[object], iter(endpoint)):
            count += 1
            yield dlt.mark.with_table_name(row, entity.table)
        counts[entity.table] = count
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
    """Sweep every entity; settings fail before any request. Tests supply
    ``run``; otherwise the sweep starts now with a new run ID."""
    run = run or KlaviyoRun.now()
    destination = target(env, SOURCE)
    endpoints = _endpoints(api_key(read_settings(env, SOURCE)), run)
    writes = open_writes(destination.source_pipeline(DATASET))
    counts: dict[str, int] = {}
    info = writes.run(
        [
            _read(entity, endpoint, run, counts)
            for entity, endpoint in zip(ENTITIES, endpoints, strict=True)
        ]
    )
    # Every run reads every entity in full, so raw is as complete as the
    # instant the sweep started.
    coverage.publish(writes.pipeline, SOURCE, run.seen_at)
    return {
        "run_id": run.run_id,
        "seen_at": run.seen_at.isoformat(),
        **{f"{table}_rows": count for table, count in counts.items()},
        "load_ids": list(info.loads_ids),
    }
