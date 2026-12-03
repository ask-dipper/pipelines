"""``kit.windowed.load``: what any caller of a source gets, whatever the
orchestrator."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import dlt
import pytest
from dlt.extract.source import DltSource
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.loaded_schemas import SplitRawSchemaError
from analytics_ingestion.kit.migration_gates import schemata
from analytics_ingestion.kit.schema import DECLARED_ONLY, column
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


def _declared_source(
    tmp_path: Path, row: Mapping[str, object], *, new: bool
) -> WindowedSource:
    """A source that keeps only its declared columns; ``new`` declares one
    more column on the table and on its nested table, as a later release
    would."""
    top = {"id": column("id", "bigint", nullable=False)}
    nested = {"sku": column("sku", "text", nullable=True)}
    if new:
        top["added"] = column("added", "text", nullable=True)
        nested["added"] = column("added", "text", nullable=True)

    def read(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        events = dlt.resource(
            [dict(row)],
            name="events",
            columns=top,
            nested_hints={"lines": {"columns": nested}},
            schema_contract=DECLARED_ONLY,
        )
        return DltSource.from_data(dlt.Schema("fake"), "fake", [events])

    table = Table("events", ("id",), None, "Every fake event.")
    return replace(fake_source(tmp_path), tables=(table,), read=read)


def test_a_newly_declared_column_loads_into_a_frozen_table(tmp_path: Path) -> None:
    _ = load(
        _declared_source(tmp_path, {"id": 1, "lines": [{"sku": "s"}]}, new=False),
        {},
        (START, END),
    )
    row = {"id": 2, "added": "x", "lines": [{"sku": "t", "added": "y"}]}

    _ = load(_declared_source(tmp_path, row, new=True), {}, (START, END))

    with fake_source(tmp_path).pipeline({}).sql_client() as client:
        top = client.execute_sql("select added from raw_fake.events where id = 2")
        lines = client.execute_sql(
            "select added from raw_fake.events__lines where sku = 't'"
        )
    assert top == [("x",)]
    assert lines == [("y",)]


def test_an_undeclared_column_still_fails_the_load(tmp_path: Path) -> None:
    _ = load(_declared_source(tmp_path, {"id": 1}, new=False), {}, (START, END))

    with pytest.raises(PipelineStepFailed, match="frozen"):
        _ = load(
            _declared_source(tmp_path, {"id": 2, "other": "x"}, new=True),
            {},
            (START, END),
        )


def _renamed(source: WindowedSource, tmp_path: Path) -> WindowedSource:
    """``source`` as a release that renamed its raw schema would open it."""

    def pipeline(_env: Mapping[str, str]) -> Pipeline:
        return dlt.pipeline(
            "fake",
            pipelines_dir=str(tmp_path / "state"),
            destination=dlt.destinations.duckdb(str(tmp_path / "raw.duckdb")),
            dataset_name="raw_renamed",
        )

    return replace(source, pipeline=pipeline)


def _sql(source: WindowedSource, statement: str) -> None:
    with source.pipeline({}).sql_client() as client:
        _ = client.execute_sql(statement)


def _schemas(source: WindowedSource) -> set[str]:
    with source.pipeline({}).sql_client() as client:
        return set(schemata(client))


def test_a_load_refuses_a_schema_beside_the_one_it_loaded_before(
    tmp_path: Path,
) -> None:
    """A release that renames a raw schema and ships no migration must not
    start an empty copy beside the client's history."""
    source = fake_source(tmp_path)
    _ = load(source, {}, (START, END))
    renamed = _renamed(source, tmp_path)

    with pytest.raises(SplitRawSchemaError, match="raw_fake"):
        _ = load(renamed, {}, (START, END))

    assert "raw_renamed" not in _schemas(renamed)


def test_a_load_refuses_an_empty_schema_beside_the_loaded_one(tmp_path: Path) -> None:
    source = fake_source(tmp_path)
    _ = load(source, {}, (START, END))
    _sql(source, "create schema raw_renamed")

    with pytest.raises(SplitRawSchemaError, match="raw_fake"):
        _ = load(_renamed(source, tmp_path), {}, (START, END))


def test_a_source_loads_into_a_new_schema_once_the_old_one_is_gone(
    tmp_path: Path,
) -> None:
    """As after a migration moved the schema, or a drop removed it."""
    source = fake_source(tmp_path)
    _ = load(source, {}, (START, END))
    _sql(source, "drop schema raw_fake cascade")
    renamed = _renamed(source, tmp_path)

    _ = load(renamed, {}, (START, END))
    _ = load(renamed, {}, (START, END))

    assert "raw_renamed" in _schemas(renamed)


def test_a_source_that_read_no_rows_loads_again(tmp_path: Path) -> None:
    rows: list[dict[str, object]] = []

    def read(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        return DltSource.from_data(
            dlt.Schema("fake"), "fake", [dlt.resource(list(rows), name="events")]
        )

    table = Table("events", ("id",), "at", "Every fake event.")
    source = replace(fake_source(tmp_path), tables=(table,), read=read)
    _ = load(source, {}, (START, END))
    rows.append({"id": 1, "at": START})

    metadata = load(source, {}, (START, END))

    assert metadata["events_rows"] == 1
