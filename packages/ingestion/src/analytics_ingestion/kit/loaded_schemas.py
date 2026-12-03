"""The raw schemas each source has loaded into, so a load never starts a
second copy of a source beside the first (ADR 0075).

A release that renames a raw schema and ships no migration would otherwise
load into an empty schema under the new name while the client's history stays
under the old one. ``pipelines.raw_schema_records`` sits in the warehouse
beside the raw data and names the source, which a rename of its schema does
not change. Before a load writes, ``claim`` refuses when a schema the source
loaded into before still exists under another name, and otherwise records the
schema this load writes to.

A schema that is gone was migrated or dropped, so its record refuses nothing
and nothing has to delete it. Records are only appended, as coverage records
are (``kit.coverage``), since DuckLake refuses concurrent updates of a table.
"""

from collections.abc import Sequence

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.migration_gates import schemata

SCHEMA = "pipelines"
RECORDS = "raw_schema_records"


class SplitRawSchemaError(RuntimeError):
    """Raised when a load would write beside the schema that holds the
    source's earlier loads."""


def claim(pipeline: Pipeline, source: str) -> None:
    """Record that ``source`` loads into the dataset of ``pipeline``, or
    raise ``SplitRawSchemaError`` when another schema it loaded into exists."""
    with pipeline.sql_client() as client:
        current = client.dataset_name
        with client.with_alternative_dataset_name(SCHEMA):
            records = client.make_qualified_table_name(RECORDS)
            ledger = client.fully_qualified_dataset_name()
        select = f"select distinct raw_schema from {records} where source = %s"
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(select, source)
        except DestinationUndefinedEntity:
            _ = client.execute_sql(f"create schema if not exists {ledger}")
            _ = client.execute_sql(
                f"create table if not exists {records} (source varchar not null, "
                "raw_schema varchar not null, "
                "recorded_at timestamp with time zone not null)"
            )
            rows = []
        recorded = {str(name) for (name,) in rows or []}
        existing = schemata(client)
        left = sorted(
            existing[name.lower()]
            for name in recorded - {current}
            if name.lower() in existing
        )
        if left:
            raise SplitRawSchemaError(
                f"{source} loaded into {', '.join(left)} before, and this "
                f"release loads it into {current}. The release may have "
                "renamed the schema without migrating it. Nothing was loaded. "
                "Go back to the previous release."
            )
        if current not in recorded:
            _ = client.execute_sql(
                f"insert into {records} values (%s, %s, current_timestamp)",
                source,
                current,
            )
