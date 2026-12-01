"""Add declared columns that existing raw tables lack (ADR 0066).

A new release can declare a column a source's raw table doesn't have yet;
dlt adds it only when a load next writes the table. Until then a reader of
the column, such as a staging model, fails. ``add_columns`` adds those
columns at once, with the statements dlt itself would run: the same types,
precision and scale, compared against what the destination holds.

Each column is added nullable, whatever its declared nullability: rows
already in the table have no value for it. Only tables that exist get
columns; a table or dataset no load has written stays for the first load to
create. Nothing is recorded in dlt's schema history, so a source's dlt
state and stored schema stay as its loads left them, and its next load finds
the columns already there.
"""

from collections.abc import Iterable, Mapping

from dlt.common.destination import TDestinationReferenceArg
from dlt.common.destination.client import DestinationClientDwhConfiguration
from dlt.common.destination.reference import Destination
from dlt.common.schema import Schema
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns
from dlt.common.schema.utils import new_table
from dlt.destinations.job_client_impl import SqlJobClientBase


def _nullable(name: str, hint: TColumnSchema) -> TColumnSchema:
    """The hints that decide ``name``'s SQL type; others, such as keys,
    are left out."""
    column: TColumnSchema = {"name": name, "nullable": True}
    if "data_type" in hint:
        column["data_type"] = hint["data_type"]
    if "precision" in hint:
        column["precision"] = hint["precision"]
    if "scale" in hint:
        column["scale"] = hint["scale"]
    if "timezone" in hint:
        column["timezone"] = hint["timezone"]
    return column


def job_client(
    destination: TDestinationReferenceArg,
    dataset: str,
    declared: Mapping[str, TTableSchemaColumns],
) -> SqlJobClientBase:
    """dlt's job client for ``dataset``, holding ``declared`` as nullable
    columns. Building it opens no connection."""
    schema = Schema("declared_columns")
    for table, hints in declared.items():
        columns = [_nullable(name, hint) for name, hint in hints.items()]
        _ = schema.update_table(new_table(table, columns=columns))
    reference = Destination.from_reference(destination)
    if reference is None:
        raise TypeError(f"{destination!r} is not a destination")
    config = reference.spec()
    if not isinstance(config, DestinationClientDwhConfiguration):
        raise TypeError(f"{reference.destination_name} is not a warehouse")
    config.dataset_name = dataset
    client = reference.client(schema, config)
    if not isinstance(client, SqlJobClientBase):
        raise TypeError(f"{reference.destination_name} is not a SQL destination")
    return client


def update_sql(
    client: SqlJobClientBase, stored: Iterable[tuple[str, TTableSchemaColumns]]
) -> list[str]:
    """The statements that add the client's declared columns missing from
    ``stored`` (table to its columns in the destination), for tables that
    exist."""
    existing = [(table, columns) for table, columns in stored if columns]
    # dlt's own builder for its schema updates, the one internal used here.
    statements, _ = client._build_schema_update_sql(existing)  # pyright: ignore[reportPrivateUsage]  # dlt has no public builder for ALTER statements.
    return [statement.rstrip() for statement in statements]


def add_columns(
    destination: TDestinationReferenceArg,
    dataset: str,
    declared: Mapping[str, TTableSchemaColumns],
) -> dict[str, list[str]]:
    """Add to each existing table of ``dataset`` the ``declared`` columns it
    lacks; the names added, by table. Empty when nothing was missing."""
    client = job_client(destination, dataset, declared)
    with client:
        stored = dict(client.get_storage_tables(declared))
        statements = update_sql(client, stored.items())
        if statements:
            client.sql_client.execute_many(statements)  # pyright: ignore[reportUnknownMemberType]  # dlt types its SQL client's cursor loosely.
    return {
        table: sorted(set(hints) - set(stored[table]))
        for table, hints in declared.items()
        if stored.get(table) and set(hints) - set(stored[table])
    }
