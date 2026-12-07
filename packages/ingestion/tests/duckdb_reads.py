"""Read-only views of a DuckDB file a test pipeline has loaded."""

from datetime import UTC, datetime
from pathlib import Path

import duckdb

from analytics_ingestion.kit.runtime import target_name


def raw_file(root: Path, source: str) -> Path:
    """The local raw file of ``source``, named as client.yaml lists it
    (``fairing``, ``google_sheets.c``), under the test's ``root``."""
    name = target_name(source)
    return root / "state" / name / "local" / f"{name}.duckdb"


def raw_rows(database: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    """Run ``sql`` against ``database`` read-only, with timestamps in UTC."""
    with duckdb.connect(
        str(database), read_only=True, config={"threads": 1}
    ) as connection:
        _ = connection.execute("SET TimeZone = 'UTC'")
        return connection.execute(sql, args).fetchall()


def source_rows(
    root: Path, source: str, sql: str, *args: object
) -> list[tuple[object, ...]]:
    """Run ``sql`` against ``source``'s local raw file under ``root``."""
    return raw_rows(raw_file(root, source), sql, *args)


def raw_count(database: Path, table: str) -> int:
    """Count the rows of ``table`` (schema-qualified when needed)."""
    [(found,)] = raw_rows(database, f"select count(*) from {table}")
    assert isinstance(found, int)
    return found


def coverage(database: Path) -> dict[str, datetime]:
    """``pipelines.coverage`` as a reader sees it: source to complete_until.
    Empty before any source has published."""
    if not raw_rows(
        database,
        "select 1 from information_schema.tables"
        " where table_schema = 'pipelines' and table_name = 'coverage'",
    ):
        return {}
    rows = raw_rows(database, "select source, complete_until from pipelines.coverage")
    found: dict[str, datetime] = {}
    for source, until in rows:
        assert isinstance(until, datetime)
        assert str(source) not in found, "one row per source"
        found[str(source)] = until.astimezone(UTC)
    return found
