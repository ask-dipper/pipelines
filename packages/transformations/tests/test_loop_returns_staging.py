"""Loop headers stage one row per return with exact money and order GIDs."""

import os
import subprocess
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.client_files import write_client

# Real dbt project nodes these tests execute (ADR 0026).
MODELS = (
    "stg_loop_returns__headers",
    "stg_loop_returns__return_lines",
    "stg_loop_returns__exchange_lines",
)
pytestmark = pytest.mark.dbt(*(f"+{model}" for model in MODELS))

ROOT = Path(__file__).parents[1]


def test_headers_stage_each_return(tmp_path: Path) -> None:
    raw = tmp_path / "loop.duckdb"
    with duckdb.connect(str(raw)) as db:
        _ = db.execute("create schema raw_loop_returns")
        _ = db.execute("""
            create table raw_loop_returns.returns as
            select 'r' || n as _dlt_id, 'shop' as shop_id,
                cast(n as varchar) as return_id,
                '123' as shopify_order_id, 'closed' as return_state,
                timestamptz '2026-07-02 10:00:00+00' as created_at,
                timestamptz '2026-07-02 11:00:00+00' as updated_at,
                'USD' as currency,
                cast(189.48 as decimal(38,9)) as return_total,
                cast(174.48 as decimal(38,9)) as refund,
                cast(15 as decimal(38,9)) as handling_fee,
                cast(0 as decimal(38,9)) as gift_card,
                cast(null as decimal(38,9)) as exchange_total,
                cast(0 as decimal(38,9)) as upsell
            from range(1, 5) as fixture(n);
            create table raw_loop_returns.returns__return_lines as
            select 'r2' as _dlt_parent_id, 'a' as line_item_id,
                '42' as provider_line_item_id,
                'p' as product_id, 'v' as variant_id, 'A' as sku, 'Item' as title,
                12 as price, 1 as discount, 2 as tax, 13 as refund,
                timestamptz '2026-07-02 12:00:00+00' as returned_at,
                'v2' as exchange_variant, 'Size' as return_reason,
                'Fit' as parent_return_reason, '001' as barcode;
            create table raw_loop_returns.returns__exchange_lines as
            select 'r2' as _dlt_parent_id, 'b' as exchange_id, 'p' as product_id,
                'v2' as variant_id, 'B' as sku, 'Item' as title, 'exchange' as type,
                15 as price, 0 as discount, 2 as tax, 17 as total;
        """)
    result = subprocess.run(
        [
            "analytics-dbt",
            "build",
            "--quiet",
            "--select",
            *MODELS,
            "--indirect-selection",
            "cautious",
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(ROOT / "dbt"),
            "--target-path",
            str(tmp_path / "target"),
            "--log-path",
            str(tmp_path / "logs"),
        ],
        env=os.environ
        | write_client(tmp_path, "loop_returns")
        | {
            "ANALYTICS_ENVIRONMENT": "ci",
            "DBT_NAMESPACE": "loop",
            "DUCKDB_PATH": str(raw),
        },
        capture_output=True,
        text=True,
        timeout=90,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(raw)) as db:
        rows = db.execute(
            "select return_id, handling_fee_amount, exchange_total_amount "
            "from loop_staging.stg_loop_returns__headers "
            "order by return_id"
        ).fetchall()
        assert db.execute(
            "select return_id, sku, refund_amount, shopify_line_item_id "
            "from loop_staging.stg_loop_returns__return_lines"
        ).fetchall() == [("2", "A", 13, "gid://shopify/LineItem/42")]
        assert db.execute(
            "select return_id, sku, total_amount "
            "from loop_staging.stg_loop_returns__exchange_lines"
        ).fetchall() == [("2", "B", 17)]
        order_ids = db.execute(
            "select distinct order_id from loop_staging.stg_loop_returns__headers"
        ).fetchall()
    assert order_ids == [("gid://shopify/Order/123",)]
    assert rows == [
        ("1", Decimal("15"), None),
        ("2", Decimal("15"), None),
        ("3", Decimal("15"), None),
        ("4", Decimal("15"), None),
    ]
