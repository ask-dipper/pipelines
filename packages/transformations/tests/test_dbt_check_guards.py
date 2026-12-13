"""Regression guards for dbt_check and dbt_build migration and skip checks."""

from __future__ import annotations

import shutil
from collections.abc import Mapping
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from analytics_client_config import MIGRATION_STATUS_VARIABLE, write_pending_status
from dulwich import porcelain

from analytics_transformations.dbt_runs import (
    PendingMigrationError,
    Where,
    unloaded,
)
from analytics_transformations.defs import dbt_build
from analytics_transformations.defs import dbt_check as module
from tests.client_files import write_client
from tests.client_repository import AUTHOR, DBT, dbt_env, mounted_env
from tests.model_build import rows
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

pytestmark = pytest.mark.dbt("fqn:*", "source:*")

SAMPLE_CLIENT = Path(__file__).parents[3] / "examples/sample-client/transform"


def _write_loaded(database: Path) -> None:
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    with duckdb.connect(str(database)) as con:
        _ = con.execute(
            "create table raw_shopify_orders.order_ids (shop_id text, order_id text)"
        )


def _sample_repository(tmp_path: Path, files: Mapping[str, str]) -> tuple[Path, str]:
    repo = tmp_path / "client"
    _ = shutil.copytree(SAMPLE_CLIENT, repo / "transform")
    _ = porcelain.init(str(repo))
    for rel, body in files.items():
        path = repo / rel
        if not body and path.exists():
            path.unlink()
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(body)
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    commit = porcelain.commit(
        str(repo), message=b"draft", author=AUTHOR, sign=False
    ).decode()
    return repo, commit


def _seed_stale_klaviyo_scratch(database: Path, name: str) -> None:
    ns = module.scratch_namespace({"ANALYTICS_ENVIRONMENT": "local"}, name)
    schema = f"{ns}_staging"
    with duckdb.connect(str(database)) as con:
        _ = con.execute(f"create schema if not exists {schema}")
        _ = con.execute(
            f"create or replace table {schema}.stg_klaviyo__events as "
            "select 'stale'::varchar as event_name"
        )


def test_check_rejects_client_model_on_skipped_staging_even_with_stale_scratch_view(
    tmp_path: Path,
) -> None:
    _write_loaded(tmp_path / "warehouse.duckdb")
    _seed_stale_klaviyo_scratch(tmp_path / "warehouse.duckdb", "stale_model")
    repo, commit = _sample_repository(
        tmp_path,
        {
            "transform/models/marts/fct_orders__daily.sql": "",
            "transform/models/marts/_marts__models.yml": (
                "version: 2\nmodels:\n  - name: fct_events\n"
                "    description: Client events.\n"
                "    config:\n      contract: {enforced: false}\n"
                "      meta:\n        grain: One row.\n        key: [event_name]\n"
                "    columns:\n      - name: event_name\n        data_type: text\n"
                "        description: Event name.\n"
                "        config: {meta: {pii: false}}\n"
                "        data_tests: [not_null, unique]\n"
            ),
            "transform/models/marts/fct_events.sql": (
                "select event_name "
                "from {{ ref('analytics_toolkit', 'stg_klaviyo__events') }}\n"
            ),
        },
    )
    env = {
        **mounted_env(tmp_path, repo),
        **write_client(tmp_path / "config", "shopify_orders", "klaviyo"),
        "ANALYTICS_TOOLKIT_DBT": str(DBT),
    }

    with pytest.raises(dg.Failure, match="model.sample_client.fct_events") as failure:
        _ = module.check(env, commit, "stale_model")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")
    assert failure.value.metadata["nodes"] == dg.MetadataValue.json([])
    tables = failure.value.metadata["skipped_raw_tables"]
    models = failure.value.metadata["skipped_models"]
    assert isinstance(tables, dg.JsonMetadataValue) and tables.data
    assert isinstance(models, dg.JsonMetadataValue)
    assert "model.analytics_toolkit.stg_klaviyo__events" in (models.data or [])
    # A check that fails before it builds leaves the earlier one's relations.
    ns = module.scratch_namespace({"ANALYTICS_ENVIRONMENT": "local"}, "stale_model")
    stale = f"select event_name from {ns}_staging.stg_klaviyo__events"
    assert rows(tmp_path / "warehouse.duckdb", stale) == [("stale",)]


def test_check_rejects_client_test_depending_on_skipped_staging(
    tmp_path: Path,
) -> None:
    _write_loaded(tmp_path / "warehouse.duckdb")
    _seed_stale_klaviyo_scratch(tmp_path / "warehouse.duckdb", "stale_test")
    repo, commit = _sample_repository(
        tmp_path,
        {
            "transform/tests/assert_klaviyo_events.sql": (
                "select event_name "
                "from {{ ref('analytics_toolkit', 'stg_klaviyo__events') }}\n"
            ),
        },
    )
    env = {
        **mounted_env(tmp_path, repo),
        **write_client(tmp_path / "config", "shopify_orders", "klaviyo"),
        "ANALYTICS_TOOLKIT_DBT": str(DBT),
    }

    with pytest.raises(
        dg.Failure, match="test.sample_client.assert_klaviyo_events"
    ) as failure:
        _ = module.check(env, commit, "stale_test")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")
    assert failure.value.metadata["nodes"] == dg.MetadataValue.json([])


@pytest.mark.usefixtures("schema_renames")
def test_unloaded_blocks_local_canonical_file_with_legacy_schema_without_dbt_source(
    tmp_path: Path,
) -> None:
    raw_root = tmp_path / "ingestion"
    orders_db = raw_root / "shopify_orders/local/shopify_orders.duckdb"
    orders_db.parent.mkdir(parents=True)
    _write_loaded(orders_db)
    sheets_db = (
        raw_root
        / "google_sheets_company_inputs/local/google_sheets_company_inputs.duckdb"
    )
    sheets_db.parent.mkdir(parents=True)
    with duckdb.connect(str(sheets_db)) as con:
        _ = con.execute("create schema raw_company_inputs")

    config_path = tmp_path / "config" / "client.yaml"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    _ = config_path.write_text(
        "version: 1\nclient: fixture\nreporting_time_zone: America/New_York\n"
        "warehouse: ducklake\nsources:\n"
        "  shopify_orders: {history_start: 2024-01-01}\n"
        "  google_sheets:\n"
        "    company_inputs:\n"
        "      tables:\n"
        "        item_master: {spreadsheet_id: s, tab_id: 0}\n"
    )
    env = {
        **dbt_env(tmp_path),
        "ANALYTICS_CLIENT_CONFIG": str(config_path),
        "DBT_RAW_ROOT": str(raw_root),
    }

    with pytest.raises(PendingMigrationError, match="google_sheets.company_inputs"):
        _ = unloaded(env, Where(DBT, "local_check", tmp_path / "target"))


@pytest.mark.usefixtures("schema_renames")
def test_dbt_build_and_check_block_on_pending_legacy_packages_local_and_status_file(
    tmp_path: Path,
) -> None:
    repo, commit = _sample_repository(tmp_path, {})
    raw_root = tmp_path / "ingestion"
    orders_db = raw_root / "shopify_orders/local/shopify_orders.duckdb"
    orders_db.parent.mkdir(parents=True)
    _write_loaded(orders_db)
    pkg = raw_root / "shopify_orders/local/old_pipe/normalize/extracted/pkg1"
    pkg.mkdir(parents=True)
    _ = (pkg.parents[2] / "state.json").write_text(
        '{"dataset_name": "shopify_orders_raw"}'
    )
    _ = (pkg / "orders.jsonl").write_text("{}\n")

    local_env = {
        **mounted_env(tmp_path, repo),
        **write_client(tmp_path / "config", "shopify_orders"),
        "ANALYTICS_TOOLKIT_DBT": str(DBT),
        "DBT_RAW_ROOT": str(raw_root),
    }

    with pytest.raises(dg.Failure, match="Pending legacy load packages"):
        _ = dbt_build.build(local_env)
    with pytest.raises(dg.Failure, match="Pending legacy load packages") as failure:
        _ = module.check(local_env, commit, "local_pkg")
    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")

    shutil.rmtree(pkg.parents[2])
    assert dbt_build.build(local_env).commit == commit
    assert module.check(local_env, commit, "local_pkg").commit == commit

    # Remote deployments share pending legacy package status via status file.
    remote_root = tmp_path / "remote"
    remote_root.mkdir()
    _write_loaded(remote_root / "warehouse.duckdb")
    status_file = tmp_path / "artifacts" / "raw-migrations-pending.json"
    write_pending_status(status_file, ("shopify_orders",))
    remote_env = {
        **mounted_env(remote_root, repo),
        **write_client(remote_root / "config", "shopify_orders"),
        "ANALYTICS_TOOLKIT_DBT": str(DBT),
        MIGRATION_STATUS_VARIABLE: str(status_file),
    }

    with pytest.raises(dg.Failure, match="Pending legacy load packages"):
        _ = dbt_build.build(remote_env)
    with pytest.raises(dg.Failure, match="Pending legacy load packages") as failure:
        _ = module.check(remote_env, commit, "remote_pkg")
    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")

    write_pending_status(status_file, ())
    assert dbt_build.build(remote_env).commit == commit
    assert module.check(remote_env, commit, "remote_pkg").commit == commit
