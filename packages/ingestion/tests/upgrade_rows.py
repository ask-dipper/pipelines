"""The rows the upgrade rehearsal (scripts/platform.d/upgrade.sh) loaded before
the upgrade, read in the candidate's ingestion image.

    python - snapshot          print each raw table's columns, row count and
                               content hash as JSON, before raw_upgrade runs
    python - compare SNAPSHOT  fail unless the source's current raw schema
                               holds every one of those tables, columns and
                               rows unchanged

A count alone would pass a migration that kept the rows and lost their values.
"""

import json
import os
import sys
from collections.abc import Sequence
from typing import TypedDict, cast

from analytics_client_config import raw_dataset_name, renames_for_source
from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit.migration_gates import schemata, sql_client
from analytics_ingestion.kit.runtime import target

SOURCE = "shopify_orders"


class Table(TypedDict):
    columns: list[str]
    rows: int
    hash: str


def query(client: SqlClientBase[object], sql: str, *args: str) -> list[list[object]]:
    rows = cast(Sequence[Sequence[object]] | None, client.execute_sql(sql, *args))
    return [list(row) for row in rows or []]


def read(
    client: SqlClientBase[object], schema: str, only: dict[str, Table]
) -> dict[str, Table]:
    """Each of ``schema``'s own tables: the columns ``only`` names for the
    table, else all of them, with the row count and a hash of those columns'
    values. dlt's bookkeeping tables change with every load."""
    found: dict[str, Table] = {}
    for [name] in query(
        client,
        "select table_name from information_schema.tables where table_catalog = "
        "current_database() and table_schema = %s and table_type = 'BASE TABLE'",
        schema,
    ):
        table = str(name)
        if table.startswith("_dlt"):
            continue
        present = sorted(
            str(column)
            for [column] in query(
                client,
                "select column_name from information_schema.columns where "
                "table_catalog = current_database() and table_schema = %s "
                "and table_name = %s",
                schema,
                table,
            )
        )
        wanted = only[table]["columns"] if table in only else present
        columns = [column for column in wanted if column in present]
        quoted = ", ".join(f'"{column}"' for column in columns)
        [[rows, digest]] = query(
            client,
            f'select count(*), bit_xor(hash({quoted})) from "{schema}"."{table}"',
        )
        found[table] = {
            "columns": columns,
            "rows": cast(int, rows),
            "hash": str(digest),
        }
    return found


def main(arguments: list[str]) -> int:
    current = raw_dataset_name(SOURCE)
    where = target(os.environ, SOURCE)
    with sql_client(where.destination(), current) as client:
        match arguments:
            case ["snapshot"]:
                known = [current, *(r.old_schema for r in renames_for_source(SOURCE))]
                existing = schemata(client)
                holds = [existing[n.lower()] for n in known if n.lower() in existing]
                before = read(client, holds[0], {}) if len(holds) == 1 else {}
                if not any(table["rows"] for table in before.values()):
                    _ = sys.stderr.write(
                        f"The previous release's {SOURCE} rows are under none, or "
                        f"more than one, of the raw schemas this release knows "
                        f"({', '.join(known)}); the warehouse has "
                        f"{', '.join(sorted(existing.values()))}. A renamed raw "
                        "schema needs a declared migration (legacy_raw_schemas)" + "\n"
                    )
                    return 1
                _ = sys.stdout.write(json.dumps(before) + "\n")
            case ["compare", snapshot]:
                was = cast(dict[str, Table], json.loads(snapshot))
                after = read(client, current, was)
                lost = {
                    table: {"before": rows, "after": after.get(table)}
                    for table, rows in was.items()
                    if after.get(table) != rows
                }
                if lost:
                    _ = sys.stderr.write(
                        f"The upgrade changed or lost rows loaded before it, in "
                        f"{current}: {json.dumps(lost)}" + "\n"
                    )
                    return 1
            case _:
                _ = sys.stderr.write(__doc__ or "")
                return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
