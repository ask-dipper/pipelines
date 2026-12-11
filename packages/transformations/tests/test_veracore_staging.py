"""VeraCore comes through staging renamed, typed and keyed. The loader keeps
VeraCore's times and flags as text; staging types them, marks the warehouse
orders of fully canceled orders and leaves out voided packages. Each VeraCore
system is a named connection that loads raw_<name> (ADR 0067); staging reads
every enabled one and names it in the connection column."""

import os
from decimal import Decimal
from pathlib import Path
from typing import cast

import duckdb
import pytest
import yaml

from analytics_transformations.dbt_runs import Unloaded, Where, unloaded
from analytics_transformations.manifest_values import mapping, sequence, text
from tests.model_build import ROOT, Staging, build_models, rows, run_dbt
from tests.veracore_fixtures import raw_tables

PROJECT = ROOT / "dbt"

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_veracore__warehouse_orders",
    "+stg_veracore__warehouse_order_items",
    "+stg_veracore__packages",
    "+stg_veracore__package_items",
    "+stg_veracore__canceled_orders",
    "+stg_veracore__canceled_order_items",
    "+stg_veracore__offers",
    "+stg_veracore__inventory",
    "+stg_veracore__orders",
    "+stg_veracore__order_products",
    "+stg_veracore__inventory_balances",
    "+stg_veracore__backorders",
    "+stg_veracore__receipts",
)


# Connection ``oms``, the one the fixture client.yaml lists.
STAGING = Staging(
    ("veracore",), namespace="veracore", raw=raw_tables("raw_veracore_oms")
)


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    assert rows(
        raw,
        "select warehouse_order_id, order_id, is_drop_ship, is_rush_order, "
        "cast(created_at as varchar), cast(ordered_at as varchar), "
        "cast(uploaded_at as varchar), is_canceled, cast(canceled_at as varchar) "
        "from veracore_staging.stg_veracore__warehouse_orders order by 1",
    ) == [
        ("501", "1", False, False, "2026-01-02 10:00:00.5")
        + ("2026-01-01 08:00:00.25", "2026-01-01 08:01:00", False, None),
        ("502", "2", False, False, "2026-01-02 10:00:00.5")
        + ("2026-01-01 08:00:00.25", "2026-01-01 08:01:00", True)
        + ("2026-01-04 09:30:00",),
    ]
    assert rows(
        raw,
        "select warehouse_order_id, item_index, order_line_number, offer_id, "
        "quantity_to_ship from veracore_staging.stg_veracore__warehouse_order_items "
        "order by 2",
    ) == [("501", 0, None, "BLANKET-1", 2), ("501", 1, None, "THROW-2", 2)]
    assert rows(
        raw,
        "select is_inactive, offer_id, cast(created_at_server_time as varchar) "
        "from veracore_staging.stg_veracore__offers",
    ) == [(True, "BLANKET-1", "2016-06-20 14:09:55.67")]
    assert rows(
        raw,
        "select warehouse_system_id, available_quantity, "
        "available_with_reserved_quantity "
        "from veracore_staging.stg_veracore__inventory order by 1",
    ) == [("WHEAST", 21, 24), ("WHWEST", 0, 3)]
    assert rows(
        raw,
        "select order_id, offer_id, quantity_canceled "
        "from veracore_staging.stg_veracore__canceled_order_items",
    ) == [("2", "THROW-2", 1)]


def test_orders_keep_their_classification_and_list_their_products(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    assert rows(
        raw,
        "select order_id, order_status_when_read, order_processing_stream, "
        "campaign_id, is_rush_order, is_unprocessed, cast(ordered_at as varchar) "
        "from veracore_staging.stg_veracore__orders order by 1",
    ) == [
        ("2", "Complete", "Default", "BFCM", False, False, "2026-01-01 08:00:00.25"),
        ("9", "Unprocessed", None, "BFCM", False, True, "2026-01-01 08:00:00.25"),
    ]
    assert rows(
        raw,
        "select order_id, product_index, offer_id, product_id, quantity_ordered, "
        "requested_carrier_code, ship_to_city "
        "from veracore_staging.stg_veracore__order_products order by 1, 2",
    ) == [
        ("2", 0, "BUNDLE-9", "BLANKET-1", 1, "U11", "Provo"),
        ("2", 1, "BUNDLE-9", "PILLOW-3", 2, "U11", "Provo"),
        ("9", 0, "THROW-2", "THROW-2", 1, "U11", "Provo"),
    ]


def test_report_text_becomes_numbers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    # A report may group thousands with commas or write a fraction.
    assert rows(
        raw,
        "select cast(snapshot_date as varchar), warehouse_id, on_hand_quantity, "
        "available_quantity, warehouse_reorder_point, product_version_date_text "
        "from veracore_staging.stg_veracore__inventory_balances order by 1, 2",
    ) == [
        # Each day read keeps its own copy.
        ("2026-01-01", "WHEAST", Decimal(1100), Decimal(21), None, "01/02/2026"),
        ("2026-01-02", "WHEAST", Decimal(1030), Decimal(21), None, "01/02/2026"),
        ("2026-01-02", "WHWEST", Decimal(30), Decimal(21), None, "01/02/2026"),
    ]
    assert rows(
        raw,
        "select order_id, product_id, quantity_ordered, quantity_backordered, "
        "order_date_text from veracore_staging.stg_veracore__backorders",
    ) == [("9", "THROW-2", Decimal(2), Decimal(2), "01/01/2026")]
    assert rows(
        raw,
        "select product_id, quantity_received, received_at_text, "
        "transaction_details from veracore_staging.stg_veracore__receipts",
    ) == [("BLANKET-1", Decimal(40), "01/02/2026 09:15:00 AM", "PO 77")]


def test_a_voided_package_is_left_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    _ = STAGING.build(monkeypatch, raw)

    assert rows(
        raw,
        "select package_id, actual_freight_amount, cast(recorded_as_shipped_at "
        "as varchar) from veracore_staging.stg_veracore__packages",
    ) == [("p701", Decimal("7.25"), "2026-01-03 15:00:00")]
    assert rows(
        raw,
        "select package_id, item_index, quantity_in_package "
        "from veracore_staging.stg_veracore__package_items",
    ) == [("p701", 0, 1)]
    # Raw keeps the voided package.
    assert rows(raw, "select count(*) from raw_veracore_oms.packages") == [(2,)]


def _connections(folder: Path, monkeypatch: pytest.MonkeyPatch, *names: str) -> None:
    """A client.yaml whose VeraCore block lists connections ``names``."""
    client = folder / "client.yaml"
    _ = client.write_text(
        "version: 1\nclient: fixture\nreporting_time_zone: America/New_York\n"
        "warehouse: ducklake\nsources:\n  veracore:\n"
        + "".join(f"    {name}:\n      history_start: 2024-01-01\n" for name in names)
    )
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(client))


# Connection b: the same IDs as a, but none canceled, another warehouse, and
# warehouse_orders with its columns in another order, as dlt orders them by
# first sight.
SECOND = """
delete from raw_veracore_b.canceled_orders__items;
delete from raw_veracore_b.canceled_orders;
update raw_veracore_b.warehouse_orders
    set facility__id = 'WHWEST', facility__name = 'Texas';
create table raw_veracore_b.reordered as select facility__name, _dlt_id, facility__id,
    * exclude (facility__name, _dlt_id, facility__id)
    from raw_veracore_b.warehouse_orders;
drop table raw_veracore_b.warehouse_orders;
alter table raw_veracore_b.reordered rename to warehouse_orders;
"""


def test_each_connection_is_read_and_named(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(
            raw_tables("raw_veracore_a") + raw_tables("raw_veracore_b") + SECOND
        )
    _connections(tmp_path, monkeypatch, "a", "b")
    built = build_models(raw, namespace="veracore")

    # Raw columns are read unquoted, as every staging model reads them:
    # Snowflake folds them to upper case, which a quoted lower-case name misses.
    compiled = next(built.glob("compiled/**/stg_veracore__warehouse_orders.sql"))
    sql = compiled.read_text()
    assert "warehouse_order_id" in sql
    assert '"warehouse_order_id"' not in sql
    # Columns match by name, and a canceled order marks only its own
    # connection's warehouse orders.
    assert rows(
        raw,
        "select connection, warehouse_order_id, warehouse_system_id, "
        "warehouse_name, is_canceled "
        "from veracore_staging.stg_veracore__warehouse_orders order by 1, 2",
    ) == [
        ("a", "501", "WHEAST", "Pennsylvania", False),
        ("a", "502", "WHEAST", "Pennsylvania", True),
        ("b", "501", "WHWEST", "Texas", False),
        ("b", "502", "WHWEST", "Texas", False),
    ]
    # The same dlt IDs in both connections join only within their own.
    for model, expected in (
        ("warehouse_order_items", [("a", 2), ("b", 2)]),
        ("package_items", [("a", 1), ("b", 1)]),
        ("inventory", [("a", 2), ("b", 2)]),
        ("canceled_order_items", [("a", 1)]),
    ):
        assert (
            rows(
                raw,
                "select connection, count(*) "
                f"from veracore_staging.stg_veracore__{model} group by 1 order by 1",
            )
            == expected
        ), model


def test_a_table_one_connection_lacks_is_read_from_the_others(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(
            raw_tables("raw_veracore_a") + "create schema raw_veracore_b; create table "
            "raw_veracore_b.warehouse_orders as "
            "select * from raw_veracore_a.warehouse_orders;"
        )
    _connections(tmp_path, monkeypatch, "a", "b")
    _ = build_models(raw, namespace="veracore")

    assert rows(
        raw,
        "select connection, count(*) from veracore_staging.stg_veracore__offers "
        "group by 1",
    ) == [("a", 1)]
    assert rows(
        raw,
        "select connection, count(*) "
        "from veracore_staging.stg_veracore__warehouse_orders group by 1 order by 1",
    ) == [("a", 2), ("b", 2)]
    # No VeraCore table is missing while one connection has it.
    env = dict(os.environ) | {"ANALYTICS_ENVIRONMENT": "ci", "DUCKDB_PATH": str(raw)}
    assert unloaded(env, Where(PROJECT, "veracore", tmp_path / "missing")) == Unloaded(
        (), ()
    )


def test_local_runs_read_each_connections_own_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ADR 0029 and 0067: on the local target, connection <name> reads
    <name>/local/<name>.duckdb; one with no file yet, c, is left out."""
    root = tmp_path / "ingestion"
    files = {
        name: root / f"veracore_{name}" / "local" / f"veracore_{name}.duckdb"
        for name in ("a", "b")
    }
    for name, path in files.items():
        path.parent.mkdir(parents=True)
        with duckdb.connect(str(path)) as db:
            _ = db.execute(raw_tables(f"raw_veracore_{name}"))
    _connections(tmp_path, monkeypatch, "a", "b", "c")
    warehouse = tmp_path / "warehouse.duckdb"
    # Only a build runs the hook that attaches the raw files.
    env = dict(os.environ) | {
        "ANALYTICS_ENVIRONMENT": "ci",
        "DBT_NAMESPACE": "veracore",
        "DUCKDB_PATH": str(warehouse),
        "DBT_RAW_ROOT": str(root),
    }
    run_dbt(
        ["dbt", "build", "--project-dir", str(PROJECT), "--profiles-dir"]
        + [str(PROJECT), "--target-path", str(tmp_path / "target")],
        env,
        timeout=240,
    )

    with duckdb.connect(str(warehouse), read_only=True) as db:
        for name, path in files.items():
            _ = db.execute(f"attach '{path}' as raw_veracore_{name} (read_only)")
        assert db.execute(
            "select connection, offer_id "
            "from veracore_staging.stg_veracore__offers order by 1"
        ).fetchall() == [("a", "BLANKET-1"), ("b", "BLANKET-1")]


def test_every_uniqueness_test_starts_with_the_connection() -> None:
    """IDs are unique only within one VeraCore system, so every model's
    uniqueness test starts with connection and is its key, if it declares one,
    and no column alone is unique."""
    models = PROJECT / "models/staging/veracore/_veracore__models.yml"
    declared = cast(dict[str, object], yaml.safe_load(models.read_text()))
    for model in map(mapping, sequence(declared["models"])):
        meta = mapping(mapping(model["config"])["meta"])
        combinations = [
            [
                text(column)
                for column in sequence(
                    mapping(mapping(test["unique_combination"])["arguments"])["columns"]
                )
            ]
            for test in map(mapping, sequence(model.get("data_tests", [])))
            if "unique_combination" in test
        ]
        assert len(combinations) == 1, model["name"]
        assert combinations[0][0] == "connection", model["name"]
        if "key" in meta:
            key = [text(column) for column in sequence(meta["key"])]
            assert combinations == [key], model["name"]
        for column in map(mapping, sequence(model["columns"])):
            assert "unique" not in sequence(column.get("data_tests", [])), column[
                "name"
            ]
