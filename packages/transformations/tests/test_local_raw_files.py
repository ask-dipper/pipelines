"""ADR 0029: the local target reads each source's raw DuckDB file read-only.

Loaders write separate raw files under the ingestion state root. With
``DBT_RAW_ROOT`` set on the local target, each enabled source with a
``meta.raw_file`` reads that file through a read-only attachment. Remote
targets (DuckLake, also DuckDB, and Snowflake) and fixture builds without the
setting keep reading the target database.
"""

import json
import os
import subprocess
from datetime import date
from pathlib import Path
from typing import cast

import duckdb
import pytest

from tests.client_files import ALL_SOURCES, write_client
from tests.goodday_fixtures import write_inventory
from tests.veracore_fixtures import raw_tables

# Real dbt project nodes these tests execute or parse (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_goodday__inventory_daily",
    "stg_shopify_orders__orders",
    "+stg_shopify_orders__order_tags",
    "+stg_veracore__offers",
)

ROOT = Path(__file__).parents[1]
GOODDAY_FILE = Path("goodday/local/goodday.duckdb")
SHOPIFY_FILE = Path("shopify_orders/local/shopify_orders.duckdb")


def _dbt(*arguments: str, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "analytics-dbt",
            *arguments,
            "--project-dir",
            str(ROOT / "dbt"),
            "--profiles-dir",
            str(ROOT / "dbt"),
            "--no-partial-parse",
        ],
        env=dict(os.environ) | env,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _local(tmp_path: Path, root: Path) -> dict[str, str]:
    return {
        "ANALYTICS_ENVIRONMENT": "ci",
        "DBT_NAMESPACE": "ci_raw_files",
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
        "DBT_RAW_ROOT": str(root),
        **write_client(tmp_path / "client", "bigquery", "shopify_orders"),
        "GOODDAY_DATASET": "goodday_raw",
    }


def test_local_build_reads_a_separate_raw_file_read_only(tmp_path: Path) -> None:
    root = tmp_path / "ingestion"
    raw = root / GOODDAY_FILE
    raw.parent.mkdir(parents=True)
    write_inventory(raw)
    before = raw.read_bytes()

    # The Shopify file is absent, but this selection does not read it.
    result = _dbt(
        "build",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "+stg_goodday__inventory_daily",
        env=_local(tmp_path, root),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert raw.read_bytes() == before
    assert not (root / SHOPIFY_FILE).exists()
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as db:
        # The warehouse holds no copy of raw tables.
        assert db.execute(
            "select count(*) from information_schema.schemata "
            "where schema_name = 'goodday_raw'"
        ).fetchone() == (0,)
        # The staging view reads the raw file through its attachment.
        _ = db.execute(f"attach '{raw}' as raw_goodday (read_only)")
        # Each reporting day keeps its last read.
        assert db.execute(
            "select inventory_date, inventory_row_id "
            "from ci_raw_files_staging.stg_goodday__inventory_daily order by 1, 2"
        ).fetchall() == [
            (date(2026, 10, 25), "old"),
            (date(2026, 10, 26), "a"),
            (date(2026, 10, 26), "b"),
            (date(2026, 10, 26), "c"),
        ]


def test_missing_raw_file_fails_the_dependent_build_clearly(tmp_path: Path) -> None:
    root = tmp_path / "ingestion"
    root.mkdir()

    result = _dbt(
        "run",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "stg_shopify_orders__orders",
        env=_local(tmp_path, root),
    )

    assert result.returncode != 0
    assert (
        f"Raw file for source shopify_orders is missing: {root / SHOPIFY_FILE}"
        in result.stdout
    ), result.stdout
    assert list(root.iterdir()) == []


def test_each_named_connection_reads_its_own_file(tmp_path: Path) -> None:
    """ADR 0067: VeraCore connection <name> loads <name>/local/<name>.duckdb;
    one that has not loaded yet has no file and is left out."""
    root = tmp_path / "ingestion"
    for name in ("east", "west"):
        raw = root / name / "local" / f"{name}.duckdb"
        raw.parent.mkdir(parents=True)
        with duckdb.connect(str(raw)) as db:
            _ = db.execute(raw_tables(f"raw_{name}"))
    client = tmp_path / "veracore" / "client.yaml"
    client.parent.mkdir()
    _ = client.write_text(
        "version: 1\nclient: fixture\nreporting_time_zone: America/New_York\n"
        "warehouse: ducklake\nsources:\n  veracore:\n"
        + "".join(
            f"    {name}:\n      history_start: 2024-01-01\n"
            for name in ("east", "north", "west")
        )
    )

    result = _dbt(
        "build",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "+stg_veracore__offers",
        env=_local(tmp_path, root) | {"ANALYTICS_CLIENT_CONFIG": str(client)},
    )

    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as db:
        for name in ("east", "west"):
            _ = db.execute(
                f"attach '{root / name / 'local' / name}.duckdb' as raw_{name} "
                "(read_only)"
            )
        assert db.execute(
            "select connection, offer_id "
            "from ci_raw_files_staging.stg_veracore__offers order by 1"
        ).fetchall() == [("east", "BLANKET-1"), ("west", "BLANKET-1")]


def test_loader_shaped_shopify_file_reads_its_lowercase_schema(
    tmp_path: Path,
) -> None:
    """The loader lowercases its default schema on DuckDB."""
    root = tmp_path / "ingestion"
    raw = root / SHOPIFY_FILE
    raw.parent.mkdir(parents=True)
    with duckdb.connect(str(raw)) as db:
        _ = db.execute("create schema shopify_orders_raw")
        _ = db.execute(
            "create table shopify_orders_raw.orders__tags as select "
            "'s1' as shop_id, 'o1' as order_id, ' Gift ' as tag"
        )

    result = _dbt(
        "run",
        "--target-path",
        str(tmp_path / "target"),
        "--select",
        "stg_shopify_orders__order_tags",
        env=_local(tmp_path, root),
    )

    assert result.returncode == 0, result.stdout + result.stderr
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as db:
        _ = db.execute(f"attach '{raw}' as raw_shopify_orders (read_only)")
        tags = "ci_raw_files_staging.stg_shopify_orders__order_tags"
        assert db.execute(f"select normalized_tag from {tags}").fetchall() == [
            ("gift",)
        ]


def _source_relations(target: Path, env: dict[str, str]) -> dict[str, str]:
    result = _dbt("parse", "--target-path", str(target), env=env)
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = cast(
        dict[str, dict[str, dict[str, str]]],
        json.loads((target / "manifest.json").read_text()),
    )
    return {key: node["relation_name"] for key, node in manifest["sources"].items()}


# client_dbt's unit tests cover both remote environments mapping to each
# warehouse target. Here test each target's real source rendering once.
@pytest.mark.parametrize(
    ("warehouse", "database"),
    [("snowflake", "FIXTURE_RAW."), ("ducklake", '"lake".')],
)
def test_remote_targets_ignore_local_raw_files(
    tmp_path: Path, warehouse: str, database: str
) -> None:
    # Parsing opens no warehouse connection, so fixture credentials suffice.
    client = tmp_path / "client.yaml"
    _ = client.write_text(
        ALL_SOURCES.read_text().replace(
            "warehouse: ducklake", f"warehouse: {warehouse}"
        )
    )
    password = tmp_path / "catalog_password"
    _ = password.write_text("fixture")
    env = {
        "ANALYTICS_ENVIRONMENT": "development",
        "DBT_NAMESPACE": "candidate",
        "SNOWFLAKE_ACCOUNT": "fixture",
        "SNOWFLAKE_USER": "fixture",
        "SNOWFLAKE_DATABASE": "FIXTURE_RAW",
        "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
        "ANALYTICS_CLIENT_CONFIG": str(client),
    }
    plain = _source_relations(tmp_path / "plain", env)
    attached = _source_relations(
        tmp_path / "attached", env | {"DBT_RAW_ROOT": str(tmp_path)}
    )

    assert attached == plain
    assert all(name.startswith(database) for name in plain.values()), plain


def test_local_target_names_attached_files_only_when_configured(
    tmp_path: Path,
) -> None:
    env = _local(tmp_path, tmp_path)
    attached = _source_relations(tmp_path / "attached", env)
    plain = _source_relations(
        tmp_path / "plain", {k: v for k, v in env.items() if k != "DBT_RAW_ROOT"}
    )

    def database(relations: dict[str, str], source: str) -> set[str]:
        return {
            name.split(".")[0]
            for key, name in relations.items()
            if key.split(".")[2] == source
        }

    assert set(plain) == set(attached)
    assert {name.split(".")[0] for name in plain.values()} == {'"warehouse"'}
    assert database(attached, "shopify_orders") == {'"raw_shopify_orders"'}
    assert database(attached, "goodday") == {'"raw_goodday"'}


def test_every_source_reads_its_loader_file_and_lowercase_schema(
    tmp_path: Path,
) -> None:
    """Each loader writes <source>/local/<source>.duckdb under the ingestion
    state root and lowercases its dataset name on DuckDB."""
    target = tmp_path / "target"
    env = _local(tmp_path, tmp_path) | {
        "ANALYTICS_CLIENT_CONFIG": str(ALL_SOURCES),
        "SHOPIFY_ORDERS_DATASET": "ORDERS_RAW",
        "SHOPIFY_CUSTOMERS_DATASET": "CUSTOMERS_RAW",
        "LOOP_RETURNS_DATASET": "LOOP_RAW",
        "SHOPIFY_SESSIONS_DATASET": "SESSIONS_RAW",
        "SHOPIFY_LANDING_PAGES_DATASET": "LANDING_RAW",
        "SHOPIFY_COSTS_DATASET": "COSTS_RAW",
        "SHOPIFY_PRODUCTS_DATASET": "PRODUCTS_RAW",
        "SHOPIFY_DISCOUNTS_DATASET": "DISCOUNTS_RAW",
        "SHOPIFY_INVENTORY_DATASET": "INVENTORY_RAW",
        "SHOPIFY_INVENTORY_HISTORY_DATASET": "INVENTORY_HISTORY_RAW",
        "GOODDAY_DATASET": "GOODDAY_RAW",
    }
    result = _dbt("parse", "--target-path", str(target), env=env)
    assert result.returncode == 0, result.stdout + result.stderr
    manifest = cast(
        dict[str, dict[str, dict[str, object]]],
        json.loads((target / "manifest.json").read_text()),
    )
    sources = {
        (
            cast(str, node["source_name"]),
            cast(str, node["database"]),
            cast(str, node["schema"]),
            # A source with named connections reads each one's file.
            cast(dict[str, str], node["meta"]).get("raw_file", "<each connection>"),
        )
        for node in manifest["sources"].values()
    }

    assert sources == {
        (
            "shopify_orders",
            "raw_shopify_orders",
            "orders_raw",
            "shopify_orders/local/shopify_orders.duckdb",
        ),
        (
            "shopify_customers",
            "raw_shopify_customers",
            "customers_raw",
            "shopify_customers/local/shopify_customers.duckdb",
        ),
        (
            "loop_return_headers",
            "raw_loop_returns",
            "loop_raw",
            "loop_returns/local/loop_returns.duckdb",
        ),
        (
            "shopify_sessions",
            "raw_shopify_sessions",
            "sessions_raw",
            "shopify_sessions/local/shopify_sessions.duckdb",
        ),
        (
            "shopify_landing_pages",
            "raw_shopify_landing_pages",
            "landing_raw",
            "shopify_landing_pages/local/shopify_landing_pages.duckdb",
        ),
        (
            "shopify_costs",
            "raw_shopify_costs",
            "costs_raw",
            "shopify_costs/local/shopify_costs.duckdb",
        ),
        (
            "shopify_gift_cards",
            "raw_shopify_gift_cards",
            "shopify_gift_cards_raw",
            "shopify_gift_cards/local/shopify_gift_cards.duckdb",
        ),
        (
            "shopify_store_credit_summaries",
            "raw_shopify_store_credit_summaries",
            "shopify_store_credit_summaries_raw",
            "shopify_store_credit_summaries/local/shopify_store_credit_summaries.duckdb",
        ),
        (
            "shopify_store_credit_transactions",
            "raw_shopify_store_credit_transactions",
            "shopify_store_credit_transactions_raw",
            "shopify_store_credit_transactions/local/shopify_store_credit_transactions.duckdb",
        ),
        (
            "shopify_subscriptions",
            "raw_shopify_subscriptions",
            "shopify_subscriptions_raw",
            "shopify_subscriptions/local/shopify_subscriptions.duckdb",
        ),
        (
            "shopify_inventory_history",
            "raw_shopify_inventory_history",
            "inventory_history_raw",
            "shopify_inventory_history/local/shopify_inventory_history.duckdb",
        ),
        (
            "shopify_discounts",
            "raw_shopify_discounts",
            "discounts_raw",
            "shopify_discounts/local/shopify_discounts.duckdb",
        ),
        (
            "shopify_products",
            "raw_shopify_products",
            "products_raw",
            "shopify_products/local/shopify_products.duckdb",
        ),
        (
            "shopify_inventory",
            "raw_shopify_inventory",
            "inventory_raw",
            "shopify_inventory/local/shopify_inventory.duckdb",
        ),
        (
            "goodday",
            "raw_goodday",
            "goodday_raw",
            "goodday/local/goodday.duckdb",
        ),
        (
            "tiktok_ads",
            "raw_tiktok_ads",
            "raw_tiktok_ads",
            "tiktok_ads/local/tiktok_ads.duckdb",
        ),
        (
            "google_ads",
            "raw_google_ads",
            "raw_google_ads",
            "google_ads/local/google_ads.duckdb",
        ),
        (
            "google_search_console",
            "raw_google_search_console",
            "raw_google_search_console",
            "google_search_console/local/google_search_console.duckdb",
        ),
        (
            "meta_ads",
            "raw_meta_ads",
            "raw_meta_ads",
            "meta_ads/local/meta_ads.duckdb",
        ),
        # The Klaviyo loader names its dataset itself; no setting renames it.
        (
            "klaviyo",
            "raw_klaviyo",
            "raw_klaviyo",
            "klaviyo/local/klaviyo.duckdb",
        ),
        # The Roster loader names its dataset itself too.
        (
            "roster",
            "raw_roster",
            "raw_roster",
            "roster/local/roster.duckdb",
        ),
        (
            "fairing",
            "raw_fairing",
            "raw_fairing",
            "fairing/local/fairing.duckdb",
        ),
        (
            "okendo",
            "raw_okendo",
            "raw_okendo",
            "okendo/local/okendo.duckdb",
        ),
        (
            "postscript",
            "raw_postscript",
            "raw_postscript",
            "postscript/local/postscript.duckdb",
        ),
        (
            "rivo",
            "raw_rivo",
            "raw_rivo",
            "rivo/local/rivo.duckdb",
        ),
        # Each VeraCore connection loads raw_<name>; dbt's own lookups name
        # the first (ADR 0067).
        (
            "veracore",
            "raw_oms",
            "raw_oms",
            "<each connection>",
        ),
        # So does the Gorgias loader.
        (
            "gorgias",
            "raw_gorgias",
            "raw_gorgias",
            "gorgias/local/gorgias.duckdb",
        ),
        # So does the Northbeam loader.
        (
            "northbeam",
            "raw_northbeam",
            "raw_northbeam",
            "northbeam/local/northbeam.duckdb",
        ),
    }
