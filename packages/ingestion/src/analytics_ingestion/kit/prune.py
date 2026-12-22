"""Delete rows of a windowed table that its companion snapshot no longer lists."""

from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.pipeline.pipeline import Pipeline

if TYPE_CHECKING:
    from analytics_ingestion.kit.windowed import Table


def prune(pipeline: Pipeline, table: Table, snapshot: str, began: datetime) -> None:
    """Remove children and parents absent from a full ID list, keeping new edits.

    A completed list may still be empty or belong to a different account.
    Stop before deleting anything if an entire existing population would go.
    """
    if table.window_field is None:
        raise ValueError(f"{snapshot} prunes {table.name}, which is not windowed")
    if not table.primary_key or (
        table.prune_scope is not None and table.prune_scope not in table.primary_key
    ):
        raise ValueError(f"Invalid prune key or scope for {table.name}")
    named = pipeline.default_schema.naming.normalize_identifier
    root_name = named(table.name)
    if root_name not in pipeline.default_schema.tables:
        return
    with pipeline.sql_client() as client:
        root = client.make_qualified_table_name(root_name)
        listed = client.make_qualified_table_name(named(snapshot))
        keys = [client.escape_column_name(named(key)) for key in table.primary_key]
        columns = ", ".join(keys)
        changed = client.escape_column_name(named(table.window_field))
        gone = f"{changed} < %s and ({columns}) not in (select {columns} from {listed})"
        matches = " and ".join(f"d.{key} = s.{key}" for key in keys)
        group = (
            f"group by d.{client.escape_column_name(named(table.prune_scope))} "
            if table.prune_scope is not None
            else ""
        )
        row_id = client.escape_column_name("_dlt_id")
        root_id = client.escape_column_name("_dlt_root_id")
        with client.begin_transaction():
            blocked = client.execute_sql(
                f"select 1 from {root} d left join {listed} s on {matches} "
                f"where d.{changed} < %s {group}"
                f"having count(*) > 0 and count(s.{keys[0]}) = 0 limit 1",
                began,
            )
            if blocked is None or blocked:
                raise ValueError(
                    f"{snapshot} could remove all eligible {table.name} rows "
                    "in a population. Nothing pruned. Verify the account and "
                    "full ID list before retrying."
                )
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
