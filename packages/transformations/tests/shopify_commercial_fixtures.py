"""The commercial raw tables of one Shopify order, and typed empty raw
children for fixtures with older order evidence."""

from pathlib import Path

import duckdb

from tests.shopify_commercial_refunds import discount_and_tax_tables, refund_tables
from tests.shopify_commercial_rows import (
    Column,
    Row,
    Tables,
    agreement_tables,
    order_tables,
)
from tests.shopify_fulfillment_fixtures import EXTRA_TABLES


def commercial_raw_tables() -> Tables:
    """Physical raw relations as (columns, rows) for one order in shop-1."""
    return {
        **order_tables(),
        **agreement_tables(),
        **refund_tables(),
        **discount_and_tax_tables(),
    }


def _create(
    db: duckdb.DuckDBPyConnection, table: str, columns: list[Column], rows: list[Row]
) -> None:
    ddl = ", ".join(f"{name} {kind}" for name, kind in columns)
    tbl = f"raw_shopify_orders.{table}"
    _ = db.execute(f"create table {tbl} ({ddl})")
    names = [name for name, _ in columns]
    values = [tuple(row.get(name) for name in names) for row in rows]
    if values:
        marks = ", ".join("?" for _ in names)
        db.executemany(f"insert into {tbl} values ({marks})", values)


def write_commercial_raw(path: Path) -> None:
    """Write every commercial raw table to ``path``."""
    with duckdb.connect(str(path)) as db:
        _ = db.execute("create schema raw_shopify_orders")
        for table, (columns, rows) in commercial_raw_tables().items():
            _create(db, table, columns, rows)


def empty_commercial_tables() -> dict[str, dict[str, str]]:
    tables = {
        name: dict(columns)
        for name, (columns, _) in commercial_raw_tables().items()
        if name not in {"orders", "orders__lines"}
    }
    tables["orders__transactions"] = {
        "shop_id": "varchar",
        "order_id": "varchar",
        "transaction_id": "varchar",
        "parent_transaction_id": "varchar",
        "created_at": "timestamptz",
        "processed_at": "timestamptz",
        "kind": "varchar",
        "status": "varchar",
        "gateway": "varchar",
        "test": "boolean",
        "error_code": "varchar",
        "amount_shop_amount": "decimal(38,9)",
        "amount_shop_currency": "varchar",
        "amount_presentment_amount": "decimal(38,9)",
        "amount_presentment_currency": "varchar",
    }
    tables["orders__refunds__transactions"] = {
        "shop_id": "varchar",
        "order_id": "varchar",
        "refund_id": "varchar",
        "transaction_id": "varchar",
    }
    return {**tables, **EXTRA_TABLES}


def create_empty_commercial_tables(db: duckdb.DuckDBPyConnection) -> None:
    for name, columns in empty_commercial_tables().items():
        _ = db.execute(
            f"create table raw_shopify_orders.{name} ("
            + ", ".join(f'"{column}" {kind}' for column, kind in columns.items())
            + ")"
        )
