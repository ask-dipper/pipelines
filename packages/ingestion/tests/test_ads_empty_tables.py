"""A run that finds nothing still creates every declared table, empty, so
staging can read an account that has no rows for one of them."""

from pathlib import Path

import pytest

from analytics_ingestion.meta_ads.fields import OBJECTS_SOURCE, SOURCE_TABLES
from analytics_ingestion.meta_ads.source import tables_for
from tests import test_meta_ads as meta
from tests.duckdb_reads import raw_count, raw_rows
from tests.meta_fakes import freeze_meta_clock


def tables(database: Path, schema: str) -> dict[str, int]:
    """Row counts of the source's own tables."""
    names = raw_rows(
        database,
        "select table_name from information_schema.tables "
        "where table_schema = ? and not starts_with(table_name, '_dlt')",
        schema,
    )
    return {str(name): raw_count(database, f"{schema}.{name}") for (name,) in names}


def test_an_empty_meta_ad_account_has_every_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The action tables are nested, so dlt would create each only when an
    insights row first carries that kind of action."""
    freeze_meta_clock(monkeypatch, meta.END)
    for source_name, top_level in SOURCE_TABLES.items():
        _ = meta.load(tmp_path, meta.Meta(), source_name=source_name)
        found = tables(
            tmp_path / f"state/{source_name}/local/{source_name}.duckdb",
            f"raw_{source_name}",
        )
        nested = [name for table in tables_for(source_name) for name in table.nested]
        expected = dict.fromkeys((*top_level, *nested), 0)
        if source_name == OBJECTS_SOURCE:
            # Each of the three id listings records when it ran, empty or not.
            expected |= {"ad_accounts": 1, "listings": 3}
        assert found == expected
