"""The raw schemas each source has loaded into, so a load never starts a
second copy of a source beside the first (ADR 0075).

A release that renames a raw schema and ships no migration would otherwise
load into an empty schema under the new name while the client's history stays
under the old one. ``pipelines.raw_schema_records`` sits in the warehouse
beside the raw data and names the source, which a rename of its schema does
not change. Before a load writes, ``claim`` refuses when a schema the source
loaded into before still exists under another name, and otherwise records the
schema this load writes to.

A migration records the schema it moved the source to (``moved``), so the
guard holds before the next load. A drop deletes the source's records
(``forget``), so the source is not held to a name something else may take.
Records are otherwise only appended, as coverage records are
(``kit.coverage``), since DuckLake refuses concurrent updates of a table.
"""

from collections.abc import Collection, Sequence

import dlt
from dlt.common.destination import TDestinationReferenceArg
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.migration_gates import schemata

SCHEMA = "pipelines"
RECORDS = "raw_schema_records"


class SplitRawSchemaError(RuntimeError):
    """Raised when a load would write beside the schema that holds the
    source's earlier loads."""


def _table(client: SqlClientBase[object]) -> str:
    with client.with_alternative_dataset_name(SCHEMA):
        return client.make_qualified_table_name(RECORDS)


def _recorded(client: SqlClientBase[object], source: str) -> set[str]:
    """The schemas recorded for ``source``, in lower case; creates the
    records on a warehouse's first use."""
    records = _table(client)
    select = f"select distinct lower(raw_schema) from {records} where source = %s"
    try:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(select, source)
    except DestinationUndefinedEntity:
        with client.with_alternative_dataset_name(SCHEMA):
            ledger = client.fully_qualified_dataset_name()
        _ = client.execute_sql(f"create schema if not exists {ledger}")
        _ = client.execute_sql(
            f"create table if not exists {records} (source varchar not null, "
            "raw_schema varchar not null, "
            "recorded_at timestamp with time zone not null)"
        )
        return set()
    return {str(name) for (name,) in rows or []}


def _record(client: SqlClientBase[object], source: str, schema: str) -> None:
    _ = client.execute_sql(
        f"insert into {_table(client)} values (%s, %s, current_timestamp)",
        source,
        schema,
    )


def claim(pipeline: Pipeline, source: str) -> None:
    """Record that ``source`` loads into the dataset of ``pipeline``, or
    raise ``SplitRawSchemaError`` when another schema it loaded into exists."""
    with pipeline.sql_client() as client:
        current = client.dataset_name
        recorded = _recorded(client, source)
        existing = schemata(client)
        left = sorted(
            existing[name] for name in recorded - {current.lower()} if name in existing
        )
        if left:
            raise SplitRawSchemaError(
                f"{source} loaded into {', '.join(left)} before, and this "
                f"release loads it into {current}. The release may have "
                "renamed the schema without migrating it. Nothing was loaded. "
                "Go back to the previous release."
            )
        if current.lower() not in recorded:
            _record(client, source, current)


def moved(
    destination: TDestinationReferenceArg, source: str, schemas: Collection[str]
) -> None:
    """Record those of ``schemas`` that exist as holding ``source``, after a
    migration moved it there."""
    with dlt.dataset(destination, SCHEMA).sql_client as client:
        recorded = _recorded(client, source)
        existing = schemata(client)
        for schema in schemas:
            if schema.lower() in existing and schema.lower() not in recorded:
                _record(client, source, existing[schema.lower()])


def forget(destination: TDestinationReferenceArg, source: str) -> None:
    """Delete the records of ``source``, after a drop of it."""
    with dlt.dataset(destination, SCHEMA).sql_client as client:
        try:
            _ = client.execute_sql(
                f"delete from {_table(client)} where source = %s", source
            )
        except DestinationUndefinedEntity:
            return
