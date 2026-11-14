"""BigQuery tables through dlt's ``sql_database`` source.

dlt reflects each table's column types and streams the query result in chunks.
The engine uses only the supplied service account and billing project, never
generic Google credentials. Query cost and duration are not capped here; the
Dagster run time limit bounds each run.
"""

from datetime import datetime

import sqlalchemy as sa
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.incremental import Incremental
from dlt.extract.resource import DltResource
from dlt.sources.sql_database import sql_table
from dlt.sources.sql_database.schema_types import TypeEngineAny
from google.cloud import bigquery
from google.oauth2 import service_account

COLUMN_DESCRIPTION = "Source column as BigQuery returned it; meaning is not governed."


def _instant(sql_type: TypeEngineAny) -> TypeEngineAny:
    """BigQuery TIMESTAMP is an absolute instant; the driver reflects it naive."""
    if isinstance(sql_type, sa.TIMESTAMP):
        return sa.TIMESTAMP(timezone=True)
    return sql_type


def read_table(
    engine: sa.Engine,
    schema: str,
    table: str,
    *,
    incremental: Incremental[datetime] | None = None,
) -> tuple[DltResource, TTableSchemaColumns]:
    """Reflect ``table`` now; the query runs as the resource is read.

    Returns the resource and its reflected columns, each with a description.
    Source columns may not start with ``_``, which loader metadata reserves.
    """
    resource = sql_table(
        credentials=engine,
        table=table,
        schema=schema,
        incremental=incremental,
        reflection_level="full_with_precision",
        chunk_size=1000,
        type_adapter_callback=_instant,
    )
    columns: TTableSchemaColumns = {}
    for name, reflected in resource.compute_table_schema().get("columns", {}).items():
        if name.startswith("_"):
            raise ValueError(
                f"BigQuery column {table}.{name} conflicts with reserved metadata"
            )
        column = reflected.copy()
        if column.get("timezone") is True:
            # dlt's default; captures stored before this reader had no hint.
            del column["timezone"]
        column["description"] = COLUMN_DESCRIPTION
        columns[name] = column
    return resource, columns


def engine_from_info(
    billing_project: str, location: str, info: dict[str, object]
) -> sa.Engine:
    """Never use generic Google credentials or an implicit billing project."""
    try:
        credentials = service_account.Credentials.from_service_account_info(  # pyright: ignore[reportUnknownMemberType]  # SDK factory lacks typed kwargs.
            info, scopes=["https://www.googleapis.com/auth/bigquery"]
        )
    except Exception:
        raise ValueError("BigQuery service-account credential is invalid") from None
    client = bigquery.Client(
        project=billing_project,
        credentials=credentials,
        location=location,
        default_query_job_config=bigquery.QueryJobConfig(use_query_cache=False),
    )
    return sa.create_engine(
        "bigquery://?user_supplied_client=True", connect_args={"client": client}
    )
