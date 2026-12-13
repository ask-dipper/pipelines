"""Stage commercial evidence from raw-shaped DuckDB fixtures without business rules.

The raw relations (``tests.shopify_commercial_fixtures``) copy the physical
names and storage types declared by the ingestion contract in
``packages/ingestion/.../shopify/order_model.py``. The staged
parents that the relationship tests reference (order lines and refunds) are
built too, so every foreign key runs against real staged rows.
"""

import os
import shutil
import subprocess
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from analytics_transformations.manifest_values import mapping, read_json, sequence, text
from tests.shopify_commercial_fixtures import write_commercial_raw

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt("+path:models/staging/shopify_orders")

ROOT = Path(__file__).parents[1]
MODELS = [
    "stg_shopify_orders__agreements",
    "stg_shopify_orders__agreement_sales",
    "stg_shopify_orders__agreement_sale_taxes",
    "stg_shopify_orders__refund_lines",
    "stg_shopify_orders__refund_adjustments",
    "stg_shopify_orders__refund_shipping_lines",
    "stg_shopify_orders__refund_duties",
    "stg_shopify_orders__shipping_lines",
    "stg_shopify_orders__discount_applications",
    "stg_shopify_orders__line_discount_allocations",
    "stg_shopify_orders__shipping_line_discount_allocations",
    "stg_shopify_orders__line_tax_lines",
    "stg_shopify_orders__shipping_line_tax_lines",
    # Staged parents that the relationship tests reference.
    "stg_shopify_orders__order_lines",
    "stg_shopify_orders__refunds",
]
CURRENCY_TEST = "shopify_commercial_currencies_match"
EXPECTED_COUNTS = {
    "stg_shopify_orders__agreements": 2,
    "stg_shopify_orders__agreement_sales": 4,
    "stg_shopify_orders__agreement_sale_taxes": 2,
    "stg_shopify_orders__refund_lines": 1,
    "stg_shopify_orders__refund_adjustments": 2,
    "stg_shopify_orders__refund_shipping_lines": 2,
    "stg_shopify_orders__refund_duties": 2,
    "stg_shopify_orders__shipping_lines": 2,
    "stg_shopify_orders__discount_applications": 3,
    "stg_shopify_orders__line_discount_allocations": 2,
    "stg_shopify_orders__shipping_line_discount_allocations": 1,
    "stg_shopify_orders__line_tax_lines": 1,
    "stg_shopify_orders__shipping_line_tax_lines": 1,
}


def _dbt(command: str, path: Path, target: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "analytics-dbt",
            command,
            "--select",
            *MODELS,
            # Named tests always run. The commercial currency test reads raw
            # orders through a source, so cautious selection would skip it.
            CURRENCY_TEST,
            "tag:shopify_commercial_cross_model",
            # Run a test only when all of its parents are selected. Otherwise
            # an existing order-level test runs against this fixture's partial
            # raw orders relation.
            "--indirect-selection",
            "cautious",
            "--quiet",
            "--warn-error-options",
            '{"error": ["NoNodesForSelectionCriteria"]}',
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
            "DBT_NAMESPACE": "commercial",
            "DUCKDB_PATH": str(path),
        },
        timeout=180,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.fixture(scope="module")
def built(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """One staged fixture; staging models are views, so copies follow raw edits."""
    raw = tmp_path_factory.mktemp("commercial") / "warehouse.duckdb"
    write_commercial_raw(raw)
    result = _dbt("build", raw, raw.parent / "target")
    assert result.returncode == 0, _output(result)
    return raw


def _copy(built: Path, tmp_path: Path) -> Path:
    # Same file name: the views name the database after it.
    raw = tmp_path / built.name
    _ = shutil.copyfile(built, raw)
    return raw


@pytest.fixture(scope="module")
def data_tests(built: Path) -> dict[str, str]:
    """Reuse executed wrappers, not inner SQL that omits test thresholds."""
    target = built.parent / "target"
    manifest = mapping(read_json(target / "manifest.json"))
    nodes = mapping(manifest["nodes"])
    results = mapping(read_json(target / "run_results.json"))
    tests: dict[str, str] = {}
    for item in sequence(results["results"]):
        result = mapping(item)
        unique_id = text(result["unique_id"])
        if not unique_id.startswith("test."):
            continue
        assert result["status"] == "pass", unique_id
        node = mapping(nodes[unique_id])
        config = mapping(node["config"])
        # This fixture selects blocking tests without persisted failure tables.
        # Stop if that changes rather than emulate another dbt materialization.
        assert text(config["severity"]).lower() == "error", unique_id
        assert not config.get("store_failures"), unique_id
        assert config.get("store_failures_as") in (None, "ephemeral"), unique_id
        path = Path(text(node["build_path"]))
        if not path.is_absolute():
            path = ROOT / "dbt" / path
        tests[unique_id] = path.read_text()
    assert tests
    assert _failed_tests(built, tests) == set()
    return tests


def _failed_tests(raw: Path, tests: dict[str, str]) -> set[str]:
    """Execute every selected wrapper; SQL errors fail pytest, not the data."""
    failed: set[str] = set()
    with duckdb.connect(str(raw), read_only=True) as db:
        for unique_id, sql in tests.items():
            _ = db.execute(sql)
            assert [column[0] for column in db.description] == [
                "failures",
                "should_warn",
                "should_error",
            ], unique_id
            rows: list[tuple[object, ...]] = db.fetchall()
            assert len(rows) == 1, unique_id
            failures, should_warn, should_error = rows[0]
            assert isinstance(failures, int), unique_id
            assert isinstance(should_warn, bool), unique_id
            assert isinstance(should_error, bool), unique_id
            if should_error:
                failed.add(unique_id.split(".")[2])
    return failed


def _output(result: subprocess.CompletedProcess[str]) -> str:
    return result.stdout + result.stderr


def test_staging_preserves_commercial_evidence(built: Path) -> None:
    raw = built
    with duckdb.connect(str(raw), read_only=True) as db:
        for model, count in EXPECTED_COUNTS.items():
            assert db.execute(
                f"select count(*) from commercial_staging.{model}"
            ).fetchone() == (count,), model

        # dlt stores Snowflake integers as NUMBER(19,0); staging must expose
        # the declared bigint rather than leak the raw numeric precision.
        assert db.execute("""
            select data_type from information_schema.columns
            where table_schema = 'commercial_staging'
                and table_name = 'stg_shopify_orders__agreement_sales'
                and column_name = 'signed_quantity'
        """).fetchone() == ("BIGINT",)

        assert (
            db.execute("""
            select table_name, column_name from information_schema.columns
            where table_schema = 'commercial_staging'
                and data_type = 'DECIMAL(19,0)'
        """).fetchall()
            == []
        )

        # Actions and line types are trimmed and upper-cased.
        # Unknown values stay visible.
        assert db.execute("""
            select sale_id, sale_type, action_type, line_type, signed_quantity,
                line_item_id, shipping_line_id,
                total_amount_shop_amount, total_amount_shop_currency_code,
                total_amount_presentment_amount, total_amount_presentment_currency_code
            from commercial_staging.stg_shopify_orders__agreement_sales order by sale_id
        """).fetchall() == [
            (
                "sale-1",
                "ProductSale",
                "RETURN",
                "PRODUCT",
                -1,
                "line-1",
                None,
                Decimal("50"),
                "USD",
                Decimal("67.5"),
                "CAD",
            ),
            (
                "sale-2",
                "ShippingLineSale",
                "REMOVAL",
                "SHIPPING",
                None,
                None,
                "ship-1",
                Decimal("10"),
                "USD",
                Decimal("13.5"),
                "CAD",
            ),
            (
                "sale-3",
                "AdditionalFeeSale",
                "ADDITION",
                "ADDITIONAL_FEE",
                None,
                None,
                None,
                Decimal("15"),
                "USD",
                Decimal("20.25"),
                "CAD",
            ),
            (
                "sale-4",
                "FeeSale",
                "ADDITION",
                "FEE",
                None,
                None,
                None,
                Decimal("5"),
                "USD",
                Decimal("6.75"),
                "CAD",
            ),
        ]
        assert db.execute("""
            select sale_id, additional_fee_id, additional_fee_name,
                additional_fee_price_shop_amount, fee_id, fee_type
            from commercial_staging.stg_shopify_orders__agreement_sales
            where sale_id in ('sale-3', 'sale-4') order by sale_id
        """).fetchall() == [
            ("sale-3", "af-1", "Restocking", Decimal("15"), None, None),
            ("sale-4", None, None, None, "fee-1", "ReturnFee"),
        ]

        # Source instants are stored as the UTC equivalent of the source time.
        assert db.execute("""
            select agreement_id, agreement_type, happened_at,
                reason, refund_id, return_id
            from commercial_staging.stg_shopify_orders__agreements order by agreement_id
        """).fetchall() == [
            (
                "agr-1",
                "RefundAgreement",
                datetime(2026, 7, 2, 16),  # noqa: DTZ001  # DuckDB returns naive TIMESTAMP values
                "refund",
                "refund-1",
                None,
            ),
            (
                "agr-2",
                "ReturnAgreement",
                datetime(2026, 7, 2, 17),  # noqa: DTZ001  # DuckDB returns naive TIMESTAMP values
                "return",
                None,
                "return-1",
            ),
        ]

        # Sale taxes keep the tax amount and the tax-line price separately.
        assert db.execute("""
            select sale_tax_id, sale_tax_position, tax_title,
                tax_rate, is_channel_liable,
                sale_tax_shop_amount, tax_price_shop_amount
            from commercial_staging.stg_shopify_orders__agreement_sale_taxes
            order by sale_tax_id
        """).fetchall() == [
            (
                "stax-1",
                0,
                "CA Sales Tax",
                Decimal("0.0825"),
                False,
                Decimal("4.125"),
                Decimal("4.125"),
            ),
            (
                "stax-2",
                1,
                "Stamp",
                None,
                None,
                Decimal("0.000000001"),
                Decimal("0.000000001"),
            ),
        ]

        # Signed adjustments and unlinked optional references keep source values.
        assert db.execute("""
            select adjustment_id, adjustment_reason, adjustment_shop_amount,
                adjustment_presentment_amount
            from commercial_staging.stg_shopify_orders__refund_adjustments
            order by adjustment_id
        """).fetchall() == [
            ("adj-1", "return handling fee", Decimal("15"), Decimal("20.25")),
            ("adj-2", None, Decimal("-4"), Decimal("-5.4")),
        ]
        assert db.execute("""
            select refund_shipping_line_id, shipping_line_id, subtotal_shop_amount
            from commercial_staging.stg_shopify_orders__refund_shipping_lines
            order by refund_shipping_line_id
        """).fetchall() == [
            ("rsl-1", "ship-1", Decimal("10")),
            ("rsl-2", None, Decimal("0")),
        ]
        assert db.execute("""
            select duty_position, duty_id, refund_shop_amount
            from commercial_staging.stg_shopify_orders__refund_duties
            order by duty_position
        """).fetchall() == [
            (0, "duty-1", Decimal("3")),
            (1, None, Decimal("1")),
        ]

        # Removed shipping lines are retained and keep their source prices.
        assert db.execute("""
            select shipping_line_id, shipping_title, shipping_code, shipping_source,
                is_removed, discounted_price_shop_amount
            from commercial_staging.stg_shopify_orders__shipping_lines
            order by shipping_line_id
        """).fetchall() == [
            ("ship-1", "Standard", "STANDARD", "shopify", False, Decimal("0")),
            ("ship-2", "Express", None, None, True, Decimal("20")),
        ]

        # Discount values keep their own currency or percentage, not both.
        assert db.execute("""
            select application_index, discount_application_type,
                target_type, discount_code,
                discount_value_type, discount_value_amount,
                    discount_value_currency_code,
                discount_value_percentage
            from commercial_staging.stg_shopify_orders__discount_applications
            order by application_index
        """).fetchall() == [
            (
                0,
                "DiscountCodeApplication",
                "LINE_ITEM",
                "SAVE10",
                "MoneyV2",
                Decimal("10"),
                "USD",
                None,
            ),
            (
                1,
                "AutomaticDiscountApplication",
                "SHIPPING_LINE",
                None,
                "PricingPercentageValue",
                None,
                None,
                Decimal("100"),
            ),
            (
                2,
                "ManualDiscountApplication",
                "LINE_ITEM",
                None,
                "MoneyV2",
                Decimal("3.333333333"),
                "USD",
                None,
            ),
        ]

        # Exact nine-place decimals survive staging for each allocation and tax line.
        assert db.execute("""
            select line_item_id, allocation_position, application_index,
                allocated_amount_shop_amount, allocated_amount_presentment_amount
            from commercial_staging.stg_shopify_orders__line_discount_allocations
            order by allocation_position
        """).fetchall() == [
            ("line-1", 0, 0, Decimal("6.666666667"), Decimal("9")),
            ("line-1", 1, 2, Decimal("3.333333333"), Decimal("4.5")),
        ]
        assert db.execute("""
            select shipping_line_id, tax_title, tax_rate, is_channel_liable,
                tax_price_shop_amount
            from commercial_staging.stg_shopify_orders__shipping_line_tax_lines
        """).fetchall() == [
            ("ship-1", "Shipping tax", None, True, Decimal("0.123456789"))
        ]


def test_currency_mismatch_fails(
    built: Path, tmp_path: Path, data_tests: dict[str, str]
) -> None:
    raw = _copy(built, tmp_path)
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(
            "update raw_shopify_orders.orders__refunds__adjustments "
            "set amount_presentment_currency = 'EUR' "
            "where adjustment_id = 'adj-1'"
        )
    assert _failed_tests(raw, data_tests) == {CURRENCY_TEST}
