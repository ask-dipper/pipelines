"""``kit.windowed.load``: what any caller of a source gets, whatever the
orchestrator."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
import pytest
from dlt.extract.source import DltSource
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.schema import DECLARED_ONLY, column
from analytics_ingestion.kit.windowed import (
    Table,
    WindowedSource,
    WindowRead,
    load,
    pipeline,
)

START = datetime(2026, 7, 1, tzinfo=UTC)
END = datetime(2026, 7, 2, tzinfo=UTC)
TABLES = (
    Table("events", ("id",), "at", "Every fake event."),
    Table("lists", ("id",), None, "Every fake list, as it is now."),
)


def local(tmp_path: Path) -> dict[str, str]:
    """The local target, with its state and DuckDB file under ``tmp_path``."""
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path),
    }


def fake_source() -> WindowedSource:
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

    return WindowedSource("fake", TABLES, read)


def test_a_source_s_pipeline_is_named_for_its_target(tmp_path: Path) -> None:
    opened = pipeline("bigquery.goodday", local(tmp_path))

    assert opened.pipeline_name == "bigquery_goodday"
    assert opened.dataset_name == "raw_bigquery_goodday"
    assert Path(opened.pipelines_dir) == tmp_path / "bigquery_goodday" / "local"


def test_a_load_describes_each_table_from_the_manifest(tmp_path: Path) -> None:
    _ = load(fake_source(), local(tmp_path), (START, END))

    schema = pipeline("fake", local(tmp_path)).default_schema
    for table in TABLES:
        assert schema.get_table(table.name).get("description") == table.description


def _declared_source(row: Mapping[str, object], *, new: bool) -> WindowedSource:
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
    return replace(fake_source(), tables=(table,), read=read)


def test_a_newly_declared_column_loads_into_a_frozen_table(tmp_path: Path) -> None:
    _ = load(
        _declared_source({"id": 1, "lines": [{"sku": "s"}]}, new=False),
        local(tmp_path),
        (START, END),
    )
    row = {"id": 2, "added": "x", "lines": [{"sku": "t", "added": "y"}]}

    _ = load(_declared_source(row, new=True), local(tmp_path), (START, END))

    with pipeline("fake", local(tmp_path)).sql_client() as client:
        top = client.execute_sql("select added from raw_fake.events where id = 2")
        lines = client.execute_sql(
            "select added from raw_fake.events__lines where sku = 't'"
        )
    assert top == [("x",)]
    assert lines == [("y",)]


def test_an_undeclared_column_still_fails_the_load(tmp_path: Path) -> None:
    _ = load(_declared_source({"id": 1}, new=False), local(tmp_path), (START, END))

    with pytest.raises(PipelineStepFailed, match="frozen"):
        _ = load(
            _declared_source({"id": 2, "other": "x"}, new=True),
            local(tmp_path),
            (START, END),
        )


def test_manifest_table_names_are_unambiguous() -> None:
    with pytest.raises(ValueError, match="fake.*duplicate table events"):
        _ = replace(fake_source(), tables=(*TABLES, TABLES[0]))


def test_a_partial_read_cannot_prune_another_table() -> None:
    with pytest.raises(ValueError, match="lists.*snapshot"):
        _ = replace(TABLES[1], window_field="at", prunes="events")


@pytest.mark.parametrize(
    ("target", "message"),
    [
        ("missing", "fake.*missing"),
        ("lists", "fake.*keys.*lists.*windowed"),
        ("events", "fake.*keys.*events.*primary key"),
    ],
)
def test_pruning_requires_the_keys_of_a_windowed_table(
    target: str, message: str
) -> None:
    keys = Table("keys", ("other",), None, "Current keys.", prunes=target)
    with pytest.raises(ValueError, match=message):
        _ = replace(fake_source(), tables=(keys, *TABLES))


@pytest.mark.parametrize(
    "window",
    [(START.replace(tzinfo=None), END), (START, END.replace(tzinfo=None))],
)
def test_load_rejects_naive_bounds_before_opening_a_pipeline(
    window: tuple[datetime, datetime],
) -> None:
    with pytest.raises(ValueError, match="fake.*timezone-aware"):
        _ = load(fake_source(), {}, window)


def test_load_reads_and_records_the_repeated_hour_in_utc(tmp_path: Path) -> None:
    first = datetime(2026, 11, 1, 1, 30, tzinfo=ZoneInfo("America/New_York"))
    second = first.replace(fold=1)
    source = fake_source()

    def read(
        env: Mapping[str, str], start: datetime, end: datetime
    ) -> DltSource | WindowRead:
        assert start.tzinfo is UTC and end.tzinfo is UTC
        return source.read(env, start, end)

    report = load(replace(source, read=read), local(tmp_path), (first, second))

    assert report["window_start"] == "2026-11-01T05:30:00+00:00"
    assert report["window_end"] == "2026-11-01T06:30:00+00:00"
