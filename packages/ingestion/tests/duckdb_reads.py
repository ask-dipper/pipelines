"""Read-only views of a DuckDB file a test pipeline has loaded."""

from pathlib import Path

import duckdb


def raw_rows(database: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    """Run ``sql`` against ``database`` read-only, with timestamps in UTC."""
    with duckdb.connect(
        str(database), read_only=True, config={"threads": 1}
    ) as connection:
        _ = connection.execute("SET TimeZone = 'UTC'")
        return connection.execute(sql, args).fetchall()


def raw_count(database: Path, table: str) -> int:
    """Count the rows of ``table`` (schema-qualified when needed)."""
    [(found,)] = raw_rows(database, f"select count(*) from {table}")
    assert isinstance(found, int)
    return found
