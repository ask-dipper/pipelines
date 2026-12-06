"""Delete a dataset the toolkit wrote (ADR 0061).

The caller names what to delete; the toolkit works out the dataset from its
own definitions, so no relation or SQL comes from outside. Deleting what is
already gone does nothing and says so, so a drop is safe to repeat.
"""

from collections.abc import Mapping, Sequence
from pathlib import Path

import dlt
from dlt.common.destination import TDestinationReferenceArg
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.destinations.exceptions import DatabaseException
from dlt.destinations.job_client_impl import SqlJobClientBase
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.helpers import pipeline_drop
from dlt.pipeline.pipeline import Pipeline
from pydantic import AliasPath, BaseModel, Field

from analytics_ingestion.kit.coverage import RECORDS, SCHEMA


class DropFailed(Exception):
    """The warehouse refused a drop; the message names no credential."""


def drop_dataset(destination: TDestinationReferenceArg, dataset: str) -> bool:
    """Drop ``dataset`` and everything in it at ``destination``; False when
    there was no such dataset."""
    client = dlt.dataset(destination, dataset).sql_client
    try:
        with client:
            if not client.has_dataset():
                return False
            client.drop_dataset()
    except DatabaseException as error:
        raise DropFailed(f"The warehouse refused to drop {dataset}: {error}") from None
    return True


def _table_exists(pipeline: Pipeline, table: str) -> bool:
    with pipeline.destination_client() as client:
        if not isinstance(client, SqlJobClientBase):
            raise DropFailed("Cannot verify table ownership on this destination")
        exists, _ = client.get_storage_table(table)
        return exists


def table_hints(pipeline: Pipeline, companion: str) -> dict[str, Mapping[str, object]]:
    """dlt's table hints, including an untracked companion with no hints so
    its name alone cannot make it part of another table's drop."""
    try:
        pipeline.sync_destination()
        held: dict[str, Mapping[str, object]] = {}
        if pipeline.default_schema_name:
            schema = pipeline.default_schema
            held = {t: dict(schema.tables[t]) for t in schema.data_table_names()}
        if companion not in held and _table_exists(pipeline, companion):
            held[companion] = {}
        return held
    except (DatabaseException, PipelineStepFailed) as error:
        raise DropFailed(f"The warehouse refused to be read: {error}") from None


def drop_table(pipeline: Pipeline, table: str) -> bool:
    """Drop the table ``pipeline`` loads resource ``table`` into, with what
    dlt remembers of it: its schema and the resource's state, at the
    destination too. A later load of a resource of that name starts from
    nothing. False when the pipeline holds no such table."""
    try:
        # A state folder may be new or behind; the destination's copy rules.
        pipeline.sync_destination()
        # A pipeline that never ran has no schema.
        name = pipeline.default_schema_name
        if not name or table not in pipeline.schemas[name].data_table_names():
            if _table_exists(pipeline, table):
                raise DropFailed(
                    f"{pipeline.dataset_name}.{table} exists but is not in the dlt "
                    "schema. Inspect its ownership before deleting it."
                )
            return False
        pipeline_drop(pipeline, resources=[table])()
    except (DatabaseException, PipelineStepFailed) as error:
        raise DropFailed(f"The warehouse refused to drop {table}: {error}") from None
    return True


def drop_coverage(destination: TDestinationReferenceArg, source: str) -> int:
    """Delete ``source``'s coverage records, so the coverage view has no
    claim for it; how many there were."""
    client = dlt.dataset(destination, SCHEMA).sql_client
    try:
        with client:
            records = client.make_qualified_table_name(RECORDS)
            try:
                rows: Sequence[Sequence[object]] | None = client.execute_sql(
                    f"select count(*) from {records} where source = %s", source
                )
            except DestinationUndefinedEntity:
                return 0
            _ = client.execute_sql(f"delete from {records} where source = %s", source)
    except DatabaseException as error:
        raise DropFailed(f"The warehouse refused to delete coverage: {error}") from None
    [(count,)] = rows or [(0,)]
    return int(str(count))


# Shipped in every runtime image. A matching name prefix alone does not
# distinguish a toolkit model from a client's own staging model.
CONTRACT = Path("/opt/analytics/contract.json")


class StagingInventory(BaseModel):
    by_source: dict[str, dict[str, object]] = Field(
        validation_alias=AliasPath("staging", "by_source")
    )


def staging_names(key: str) -> set[str]:
    inventory = StagingInventory.model_validate_json(CONTRACT.read_bytes())
    return set(inventory.by_source.get(key, {}))


def drop_staging(
    destination: TDestinationReferenceArg, schema: str, key: str
) -> list[str]:
    """Drop the staging models of source folder ``key`` from ``schema``;
    the names dropped, sorted."""
    names = staging_names(key)
    if not names:
        return []
    client = dlt.dataset(destination, schema).sql_client
    dropped: list[str] = []
    try:
        with client:
            # DuckDB (including DuckLake) and Snowflake expose the comment
            # on the current object, not the last object with the same name.
            comment = (
                "table_comment"
                if client.capabilities.sqlglot_dialect == "duckdb"
                else "comment"
            )
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"select table_name, table_type, {comment} "
                "from information_schema.tables "
                "where table_catalog = current_database() and table_schema = %s",
                client.capabilities.casefold_identifier(schema),
            )
            # Validate every candidate before issuing the first DROP.
            verified: list[str] = []
            for physical, kind, marker in rows or []:
                name = str(physical)
                if name.lower() not in names:
                    continue
                if (
                    kind != "VIEW"
                    or marker != f"model.analytics_toolkit.{name.lower()}"
                ):
                    raise DropFailed(
                        f"Cannot verify toolkit ownership of {schema}.{name}; "
                        "nothing was deleted. Check who owns the existing relation."
                    )
                verified.append(name)
            for name in sorted(verified):
                # Preserve the exact spelling returned by the catalog.
                relation = (
                    client.fully_qualified_dataset_name()
                    + "."
                    + client.escape_column_name(name, casefold=False)
                )
                _ = client.execute_sql(f"drop view {relation}")
                dropped.append(name.lower())
    except DatabaseException as error:
        raise DropFailed(f"The warehouse refused to drop staging: {error}") from None
    return dropped
