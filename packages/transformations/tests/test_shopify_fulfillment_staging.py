"""Order attribution and fulfillment data come through staging renamed and typed."""

import os
import subprocess
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from tests.shopify_fulfillment_fixtures import EXTRA_ORDER_COLUMNS, EXTRA_TABLES

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+path:models/staging/shopify_orders")

ROOT = Path(__file__).parents[1]
KEYS = {"shop_id": "varchar", "order_id": "varchar"}
MODELS = [
    "stg_shopify_orders__order_attribution",
    "stg_shopify_orders__order_custom_attributes",
    "stg_shopify_orders__order_metafields",
    "stg_shopify_orders__fulfillment_orders",
    "stg_shopify_orders__fulfillment_order_lines",
    "stg_shopify_orders__fulfillment_order_holds",
    "stg_shopify_orders__fulfillments",
    "stg_shopify_orders__fulfillment_lines",
    "stg_shopify_orders__fulfillment_tracking",
]
# Values beyond the keys, by raw table; other columns stay null.
VALUES: dict[str, dict[str, str]] = {
    "orders": {
        "note": "'Gift wrap'",
        "journey_ready": "true",
        "journey_days_to_conversion": "2",
        "first_visit_occurred_at": "'2026-07-01 00:30:00-07'",
        "first_visit_utm_campaign": "'fall_sale'",
    },
    "orders__fulfillment_orders": {
        "fulfillment_order_id": "'fo-1'",
        "status": "'CLOSED'",
    },
    "orders__fulfillment_orders__lines": {
        "fulfillment_order_id": "'fo-1'",
        "fulfillment_order_line_item_id": "'fol-1'",
        "line_item_id": "'line-1'",
        "remaining_quantity": "0",
    },
    "orders__fulfillment_orders__holds": {
        "fulfillment_order_id": "'fo-1'",
        "position": "0",
        "reason": "'AWAITING_PAYMENT'",
    },
    "orders__fulfillments": {
        "fulfillment_id": "'f-1'",
        "status": "'SUCCESS'",
        "delivered_at": "'2026-07-03 12:00:00+00'",
    },
    "orders__fulfillments__lines": {
        "fulfillment_id": "'f-1'",
        "fulfillment_line_item_id": "'fl-1'",
        "quantity": "2",
    },
    "orders__fulfillments__tracking": {
        "fulfillment_id": "'f-1'",
        "position": "0",
        "number": "'1Z999'",
    },
    "orders__custom_attributes": {"position": "0", "key": "'gift'"},
    "orders__metafields": {"metafield_id": "'mf-1'", "key": "'color'"},
}


def _raw(path: Path) -> None:
    tables = {"orders": {**KEYS, **EXTRA_ORDER_COLUMNS}, **EXTRA_TABLES}
    with duckdb.connect(str(path)) as db:
        _ = db.execute("create schema raw")
        for table, columns in tables.items():
            values = {"shop_id": "'shop-1'", "order_id": "'order-1'"}
            values |= VALUES[table]
            select = ", ".join(
                f"cast({values.get(name, 'null')} as {kind}) as {name}"
                for name, kind in columns.items()
            )
            _ = db.execute(f"create table raw.{table} as select {select}")


def _build(path: Path) -> subprocess.CompletedProcess[str]:
    target = path.parent / "target"
    return subprocess.run(
        [
            "analytics-dbt",
            "build",
            "--select",
            *MODELS,
            "--quiet",
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(ROOT / "dbt"),
            "--target-path",
            str(target),
            "--log-path",
            str(target / "logs"),
        ],
        env=os.environ
        | {
            "ANALYTICS_ENVIRONMENT": "ci",
            "DBT_NAMESPACE": "fulfillment",
            "DUCKDB_PATH": str(path),
            "SHOPIFY_ORDERS_DATASET": "raw",
        },
        timeout=120,
        capture_output=True,
        text=True,
        check=False,
    )


def test_staging_renames_and_types_fulfillment_and_attribution(
    tmp_path: Path,
) -> None:
    raw = tmp_path / "warehouse.duckdb"
    _raw(raw)
    result = _build(raw)
    assert result.returncode == 0, result.stdout + result.stderr
    schema = "fulfillment_staging"
    with duckdb.connect(str(raw), read_only=True) as db:
        assert db.execute(
            "select note, journey_ready, journey_days_to_conversion,"
            " first_visit_occurred_at, first_visit_utm_campaign"
            f" from {schema}.stg_shopify_orders__order_attribution"
        ).fetchall() == [
            ("Gift wrap", True, 2, datetime(2026, 7, 1, 7, 30), "fall_sale")  # noqa: DTZ001  # DuckDB returns naive TIMESTAMP values
        ]
        assert db.execute(
            "select fulfillment_id, fulfillment_status, delivered_at"
            f" from {schema}.stg_shopify_orders__fulfillments"
        ).fetchall() == [("f-1", "SUCCESS", datetime(2026, 7, 3, 12))]  # noqa: DTZ001  # DuckDB returns naive TIMESTAMP values
        assert db.execute(
            "select line_item_id, remaining_quantity"
            f" from {schema}.stg_shopify_orders__fulfillment_order_lines"
        ).fetchall() == [("line-1", 0)]
        assert db.execute(
            "select fulfillment_line_item_id, quantity"
            f" from {schema}.stg_shopify_orders__fulfillment_lines"
        ).fetchall() == [("fl-1", 2)]
        assert db.execute(
            "select tracking_number from"
            f" {schema}.stg_shopify_orders__fulfillment_tracking"
        ).fetchall() == [("1Z999",)]
        assert db.execute(
            "select hold_reason from"
            f" {schema}.stg_shopify_orders__fulfillment_order_holds"
        ).fetchall() == [("AWAITING_PAYMENT",)]
        assert db.execute(
            "select attribute_key from"
            f" {schema}.stg_shopify_orders__order_custom_attributes"
        ).fetchall() == [("gift",)]
        assert db.execute(
            f"select metafield_key from {schema}.stg_shopify_orders__order_metafields"
        ).fetchall() == [("color",)]
