"""Declared columns a raw table lacks are added before any load writes them
(ADR 0066), the way dlt itself would add them, and a later load still works."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import dlt
import pytest
from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TColumnSchema, TSchemaContract, TTableSchemaColumns
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.declared_columns import DECLARED
from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.add_columns import add_columns, job_client, update_sql
from analytics_ingestion.kit.schema import DECLARED_ONLY, column
from analytics_ingestion.kit.windowed import Table, WindowedSource, load
from analytics_ingestion.shopify.pipeline import SCHEMA_CONTRACT
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_kit_coverage import ducklake

# Every dlt type a source declares today.
TYPES: list[TDataType] = sorted(
    {
        kind
        for tables in DECLARED.values()
        for hints in tables.values()
        for hint in hints.values()
        if (kind := hint.get("data_type")) is not None
    }
)
OLD: TTableSchemaColumns = {
    "id": column("id", "bigint", nullable=False),
    "name": column("name", "text", nullable=True),
}
NEW: TTableSchemaColumns = {
    **{f"new_{kind}": column(f"new_{kind}", kind, nullable=True) for kind in TYPES},
    "new_key": column("new_key", "text", nullable=False),
}
VALUES: dict[str, object] = {
    "new_bigint": 7,
    "new_bool": True,
    "new_date": "2026-11-30",
    "new_decimal": "1.5",
    "new_double": 2.5,
    "new_json": {"a": 1},
    "new_text": "x",
    "new_timestamp": "2026-11-30T12:00:00+00:00",
    "new_key": "k",
}
START = datetime(2026, 11, 30, tzinfo=UTC)
END = datetime(2026, 12, 1, tzinfo=UTC)
DECLARED_HERE = {
    "orders": {**OLD, **NEW},
    "orders__lines": {"sku": column("sku", "text", nullable=True), **NEW},
    "refunds": {"id": column("id", "bigint", nullable=False)},
}


def _rows(pipeline: Pipeline, sql: str) -> list[tuple[object, ...]]:
    with pipeline.sql_client() as client:
        found: Sequence[Sequence[object]] | None = client.execute_sql(sql)
    return [tuple(row) for row in found or []]


def _columns(
    pipeline: Pipeline, dataset: str
) -> dict[tuple[str, str], tuple[str, str]]:
    """``(table, column) -> (type, is_nullable)`` in ``dataset``."""
    rows = _rows(
        pipeline,
        "select table_name, column_name, data_type, is_nullable "
        f"from information_schema.columns where table_schema = '{dataset}'",
    )
    return {(str(t), str(c)): (str(kind), str(null)) for t, c, kind, null in rows}


def _loaded(pipeline: Pipeline) -> Pipeline:
    """The older shape: orders with nested lines, as a load before the
    upgrade wrote them."""
    orders = dlt.resource(
        [{"id": 1, "name": "a", "lines": [{"sku": "s"}]}], name="orders", columns=OLD
    )
    _ = pipeline.run(orders)
    return pipeline


def _versions(pipeline: Pipeline) -> int:
    [(count,)] = _rows(pipeline, "select count(*) from raw._dlt_version")
    return int(str(count))


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_missing_declared_columns_are_added_as_dlt_types_them(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = _loaded(warehouse(tmp_path))
    before = _columns(pipeline, "raw")
    versions = _versions(pipeline)

    added = add_columns(pipeline.destination, "raw", DECLARED_HERE)

    assert added == {"orders": sorted(NEW), "orders__lines": sorted(NEW)}
    after = _columns(pipeline, "raw")
    assert {key: after[key] for key in before} == before
    assert not any(table == "refunds" for table, _ in after)
    assert _rows(pipeline, "select id, name from raw.orders") == [(1, "a")]
    assert _versions(pipeline) == versions
    # The type dlt gives each hint when it creates a table itself.
    fresh = dlt.pipeline(
        "fresh",
        pipelines_dir=str(tmp_path / "fresh"),
        destination=pipeline.destination,
        dataset_name="fresh",
    )
    nullable: TTableSchemaColumns = {
        name: column(name, kind, nullable=True)
        for name, hint in NEW.items()
        if (kind := hint.get("data_type")) is not None
    }
    _ = fresh.run(dlt.resource([{"id": 1}], name="orders", columns=nullable))
    expected = _columns(fresh, "fresh")
    for table in ("orders", "orders__lines"):
        for name in NEW:
            assert after[(table, name)] == expected[("orders", name)]
            assert after[(table, name)][1] == "YES"


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_adding_twice_adds_nothing_the_second_time(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = _loaded(warehouse(tmp_path))
    _ = add_columns(pipeline.destination, "raw", DECLARED_HERE)

    assert add_columns(pipeline.destination, "raw", DECLARED_HERE) == {}


@pytest.mark.parametrize("contract", [DECLARED_ONLY, SCHEMA_CONTRACT])
@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_the_next_load_writes_the_added_columns(
    tmp_path: Path,
    warehouse: Callable[[Path], Pipeline],
    contract: TSchemaContract,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both contracts sources use: columns frozen, and Shopify's evolving."""
    pipeline = _loaded(warehouse(tmp_path))

    def opened(_name: str, _env: Mapping[str, str]) -> Pipeline:
        return pipeline

    monkeypatch.setattr(windowed, "pipeline", opened)
    _ = add_columns(pipeline.destination, "raw", DECLARED_HERE)
    versions = _versions(pipeline)

    def read(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        orders = dlt.resource(
            [{"id": 2, "name": "b", **VALUES}],
            name="orders",
            columns=DECLARED_HERE["orders"],
            schema_contract=contract,
        )
        return DltSource.from_data(dlt.Schema("coverage"), "coverage", [orders])

    table = Table("orders", ("id",), None, "Orders.")
    source = WindowedSource("coverage", (table,), read)
    _ = load(source, {}, (START, END))

    assert _rows(pipeline, "select new_text, new_key from raw.orders where id = 2") == [
        ("x", "k")
    ]
    assert _versions(pipeline) == versions + 1


def test_a_dataset_never_loaded_gets_nothing(tmp_path: Path) -> None:
    pipeline = duckdb_pipeline(tmp_path)

    assert add_columns(pipeline.destination, "raw", DECLARED_HERE) == {}


def test_snowflake_gets_one_alter_statement_with_dlt_s_type() -> None:
    """Offline: the statements are built without connecting."""
    destination = dlt.destinations.snowflake(
        credentials="snowflake://loader:secret@account/ANALYTICS"
    )
    declared: dict[str, TTableSchemaColumns] = {
        "orders": {
            "order_id": column("order_id", "text", nullable=False),
            "retail_location_id": column("retail_location_id", "text", nullable=False),
        }
    }
    stored: TColumnSchema = {"name": "order_id", "data_type": "text", "nullable": False}

    with_client = job_client(destination, "raw_shopify_orders", declared)
    sql = dlt.dataset(destination, "raw_shopify_orders", with_client.schema).sql_client
    statements = update_sql(with_client, sql, [("orders", {"order_id": stored})])

    assert statements == [
        (
            'ALTER TABLE "RAW_SHOPIFY_ORDERS"."ORDERS" '
            'ADD COLUMN "RETAIL_LOCATION_ID" VARCHAR'
        )
    ]
    assert not any("NOT NULL" in s or "CREATE" in s for s in statements)
