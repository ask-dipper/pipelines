"""``kit.windowed.load``: what any caller of a source gets, whatever the
orchestrator."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

import dlt
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import Table, WindowedSource, load

START = datetime(2026, 7, 1, tzinfo=UTC)
END = datetime(2026, 7, 2, tzinfo=UTC)
TABLES = (
    Table("events", ("id",), "at", "Every fake event."),
    Table("lists", ("id",), None, "Every fake list, as it is now."),
)


def fake_source(tmp_path: Path) -> WindowedSource:
    def pipeline(_env: Mapping[str, str]) -> Pipeline:
        return dlt.pipeline(
            "fake",
            pipelines_dir=str(tmp_path / "state"),
            destination=dlt.destinations.duckdb(str(tmp_path / "raw.duckdb")),
            dataset_name="raw_fake",
        )

    def read(_env: Mapping[str, str], start: datetime, _end: datetime) -> DltSource:
        # Hints say nothing of descriptions; the manifest holds them.
        return DltSource.from_data(
            dlt.Schema("fake"),
            "fake",
            [
                dlt.resource([{"id": 1, "at": start}], name="events"),
                dlt.resource([{"id": 1}], name="lists"),
            ],
        )

    return WindowedSource("fake", TABLES, pipeline, read)


def test_a_load_describes_each_table_from_the_manifest(tmp_path: Path) -> None:
    source = fake_source(tmp_path)

    _ = load(source, {}, (START, END))

    schema = source.pipeline({}).default_schema
    for table in TABLES:
        assert schema.get_table(table.name).get("description") == table.description
