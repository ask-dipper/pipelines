"""Delete the rows of a windowed table that its snapshot no longer lists.

A windowed table only ever gains or replaces rows, so a record deleted at the
source stays as last read. A source that can list every key it has now
declares that list as a snapshot table that ``prunes`` the windowed one.
Each load of the snapshot then deletes the windowed table's rows, and their
nested rows, whose key it does not list. A row whose window field is at or
after the moment the load started is kept: it may have been created after
the listing read past it, and the next load finds it.
"""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.pipeline.pipeline import Pipeline

if TYPE_CHECKING:
    from analytics_ingestion.kit.windowed import Table


def prune(pipeline: Pipeline, table: Table, snapshot: str, began: datetime) -> None:
    """Delete ``table``'s rows, then those of its nested tables, whose key is
    missing from ``snapshot`` and whose window field is before ``began``."""
    if table.window_field is None:
        raise ValueError(f"{snapshot} prunes {table.name}, which is not windowed")
    # The manifest keeps the source's names; dlt loaded them under its own.
    # Nested table names are dlt's already, and normalizing them again would
    # fold their double underscore.
    named = pipeline.default_schema.naming.normalize_identifier
    root_name = named(table.name)
    if root_name not in pipeline.default_schema.tables:
        return
    with pipeline.sql_client() as client:
        root = client.make_qualified_table_name(root_name)
        listed = client.make_qualified_table_name(named(snapshot))
        columns = ", ".join(
            client.escape_column_name(named(key)) for key in table.primary_key
        )
        gone = (
            f"{client.escape_column_name(named(table.window_field))} < %s "
            f"and ({columns}) not in (select {columns} from {listed})"
        )
        row_id = client.escape_column_name("_dlt_id")
        root_id = client.escape_column_name("_dlt_root_id")
        with client.begin_transaction():
            for child in table.nested:
                try:
                    client.execute_sql(
                        f"delete from {client.make_qualified_table_name(child)} "
                        f"where {root_id} in (select {row_id} from {root} "
                        f"where {gone})",
                        began,
                    )
                except DestinationUndefinedEntity:
                    continue
            client.execute_sql(f"delete from {root} where {gone}", began)
