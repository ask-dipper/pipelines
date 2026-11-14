"""Each load mode across repeated runs: SQLite stands in for BigQuery, DuckDB
is the destination."""

from pathlib import Path

import dlt
import duckdb
import pytest
import sqlalchemy as sa
from analytics_client_config import BigQueryTable
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.bigquery.runtime import TableReport, load_table
from analytics_ingestion.kit.writes import open_writes

SNAPSHOT = BigQueryTable("snapshot")
SCD2 = BigQueryTable("scd2")
CHANGES = BigQueryTable("change_timestamp", ("id",), "updated_at")


class Source:
    """A SQLite table ``items(id, name, updated_at)``."""

    def __init__(self, root: Path) -> None:
        self.engine = sa.create_engine(f"sqlite:///{root / 'source.sqlite'}")
        with self.engine.begin() as connection:
            _ = connection.exec_driver_sql(
                "create table items (id integer not null, name text, "
                "updated_at timestamp)"
            )

    def run(self, sql: str) -> None:
        with self.engine.begin() as connection:
            _ = connection.exec_driver_sql(sql)


def pipeline(root: Path) -> Pipeline:
    return dlt.pipeline(
        pipeline_name="bigquery_modes_test",
        pipelines_dir=str(root / "state"),
        destination=dlt.destinations.duckdb(str(root / "raw.duckdb")),
        dataset_name="raw_fixture",
    )


def load(root: Path, source: Source, spec: BigQueryTable) -> TableReport:
    return load_table(open_writes(pipeline(root)), source.engine, "main", "items", spec)


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(root / "raw.duckdb"), read_only=True) as conn:
        return conn.execute(sql).fetchall()


def test_snapshot_keeps_every_capture_with_evidence(tmp_path: Path) -> None:
    source = Source(tmp_path)
    source.run("insert into items values (1, 'a', '2026-01-01 00:00:00')")
    first = load(tmp_path, source, SNAPSHOT)
    source.run("insert into items values (2, 'b', '2026-01-02 00:00:00')")
    second = load(tmp_path, source, SNAPSHOT)
    assert (first.row_count, second.row_count) == (1, 2)
    assert rows(
        tmp_path,
        "select c.row_count, count(i.id) from raw_fixture.items_captures c "
        "left join raw_fixture.items i on i._capture_id = c.capture_id "
        "group by c.row_count order by 1",
    ) == [(1, 1), (2, 2)]


def test_scd2_keeps_history_and_closes_deleted_rows(tmp_path: Path) -> None:
    source = Source(tmp_path)
    source.run("insert into items values (1, 'a', null), (2, 'b', null)")
    assert load(tmp_path, source, SCD2).row_count == 2
    source.run("update items set name = 'a2' where id = 1")
    source.run("delete from items where id = 2")
    _ = load(tmp_path, source, SCD2)
    history = rows(
        tmp_path,
        "select id, name, _dlt_valid_to is null from raw_fixture.items "
        "order by id, _dlt_valid_from",
    )
    assert history == [(1, "a", False), (1, "a2", True), (2, "b", False)]


def test_scd2_unchanged_read_adds_no_versions(tmp_path: Path) -> None:
    source = Source(tmp_path)
    source.run("insert into items values (1, 'a', null)")
    _ = load(tmp_path, source, SCD2)
    _ = load(tmp_path, source, SCD2)
    assert rows(tmp_path, "select count(*) from raw_fixture.items") == [(1,)]


def test_scd2_empty_read_closes_nothing(tmp_path: Path) -> None:
    source = Source(tmp_path)
    source.run("insert into items values (1, 'a', null)")
    _ = load(tmp_path, source, SCD2)
    source.run("delete from items")
    assert load(tmp_path, source, SCD2).row_count == 0
    assert rows(tmp_path, "select _dlt_valid_to is null from raw_fixture.items") == [
        (True,)
    ]


def test_change_timestamp_reads_only_newer_rows_and_merges_on_key(
    tmp_path: Path,
) -> None:
    source = Source(tmp_path)
    source.run(
        "insert into items values (1, 'a', '2026-01-01 00:00:00'), "
        "(2, 'b', '2026-01-02 00:00:00')"
    )
    assert load(tmp_path, source, CHANGES).row_count == 2
    source.run("update items set name = 'a2', updated_at = '2026-01-03' where id = 1")
    source.run("insert into items values (3, 'c', '2026-01-04 00:00:00')")
    # Only rows past the cursor load; rows already seen at it are skipped.
    assert load(tmp_path, source, CHANGES).row_count == 2
    source.run("delete from items where id = 2")
    assert load(tmp_path, source, CHANGES).row_count == 0
    assert rows(tmp_path, "select id, name from raw_fixture.items order by id") == [
        (1, "a2"),
        (2, "b"),  # source deletes stay
        (3, "c"),
    ]


@pytest.mark.parametrize(
    ("spec", "message"),
    [
        (BigQueryTable("change_timestamp", ("missing",), "updated_at"), "missing"),
        (BigQueryTable("change_timestamp", ("id",), "changed"), "changed"),
    ],
)
def test_change_timestamp_requires_existing_columns(
    tmp_path: Path, spec: BigQueryTable, message: str
) -> None:
    with pytest.raises(ValueError, match=f"has no column {message}"):
        _ = load(tmp_path, Source(tmp_path), spec)


def test_raw_tables_and_columns_have_descriptions(tmp_path: Path) -> None:
    source = Source(tmp_path)
    source.run("insert into items values (1, 'a', '2026-01-01 00:00:00')")
    for spec in (SCD2, CHANGES):
        root = tmp_path / spec.mode
        root.mkdir()
        _ = load(root, source, spec)
        table = pipeline(root).default_schema.tables["items"]
        assert table.get("description")
        for name, column in table.get("columns", {}).items():
            if not name.startswith("_dlt_"):
                assert column.get("description"), name
