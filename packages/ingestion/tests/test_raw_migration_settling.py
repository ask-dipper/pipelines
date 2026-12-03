"""Settling a source loaded under both a legacy raw schema and its current
one, and the plan that shows it first (ADR 0075)."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import dlt
import pytest
from analytics_client_config import renames_for_source
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.declared_columns import DECLARED
from analytics_ingestion.defs import raw_upgrade
from analytics_ingestion.kit import migrations as module
from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.kit.migration_plan import plan_destination
from analytics_ingestion.kit.migrations import migrate_destination
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.source_data import owned, plan_upgrade
from tests.duckdb_reads import raw_rows
from tests.test_kit_coverage import duckdb as duckdb_pipeline
from tests.test_kit_coverage import ducklake
from tests.test_raw_migrations import (
    SHOPIFY_RENAME,
    fetch,
    pipeline_for,
    schemata,
    seed_legacy,
)
from tests.test_raw_upgrade_job import (
    OLDER,
    environment,
    older_orders,
)

NOW = datetime(2026, 12, 1, tzinfo=UTC)


def _newer_order(pipeline: Pipeline) -> None:
    """A load by the release that renamed the schema: one order, one new column."""
    _ = pipeline.run(
        dlt.resource(
            [{"id": 3, "total": 30, "note": "new"}],
            name="orders",
            write_disposition="merge",
            primary_key="id",
        )
    )


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_keeping_the_legacy_copy_replaces_the_current_schema_and_loads_resume(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    legacy = seed_legacy(warehouse, tmp_path, "shopify_orders_raw")
    current = pipeline_for(warehouse, tmp_path, "raw_shopify_orders")
    _newer_order(current)

    [migrated] = migrate_destination(
        legacy.destination, SHOPIFY_RENAME, replace_current=True
    )

    assert migrated.replaced["orders"] == 1
    assert "shopify_orders_raw" not in schemata(legacy)
    assert fetch(legacy, "select id from raw_shopify_orders.orders order by id") == [
        (1,),
        (2,),
    ]
    # The source's next load, with the state its loads under the current name
    # left, lands on the migrated tables.
    _newer_order(current)
    assert fetch(
        legacy, "select id, note from raw_shopify_orders.orders order by id"
    ) == [(1, None), (2, None), (3, "new")]
    assert (
        migrate_destination(legacy.destination, SHOPIFY_RENAME, replace_current=True)
        == []
    )


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_a_failed_replacement_keeps_the_current_schema(
    tmp_path: Path,
    warehouse: Callable[[Path], Pipeline],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    legacy = seed_legacy(warehouse, tmp_path, "shopify_orders_raw")
    _newer_order(pipeline_for(warehouse, tmp_path, "raw_shopify_orders"))
    original = module.copy_table
    seen: list[str] = []

    def fail_second(
        client: SqlClientBase[object], old_schema: str, new_schema: str, table: str
    ) -> None:
        seen.append(table)
        if len(seen) == 2:
            raise RuntimeError("simulated crash")
        original(client, old_schema, new_schema, table)

    monkeypatch.setattr(module, "copy_table", fail_second)
    with pytest.raises(RuntimeError, match="simulated crash"):
        _ = migrate_destination(
            legacy.destination, SHOPIFY_RENAME, replace_current=True
        )

    # Still the conflict it was: both copies whole, and nothing to resume.
    assert fetch(legacy, "select id from raw_shopify_orders.orders") == [(3,)]
    assert fetch(legacy, "select count(*) from shopify_orders_raw.orders") == [(2,)]
    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)
    assert plan.action == "conflict"


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_keeping_the_legacy_copy_leaves_an_interrupted_migration_to_resume(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    pipeline = seed_legacy(warehouse, tmp_path)
    with pipeline.sql_client() as client:
        module.append_ledger(client, SHOPIFY_RENAME[0], "started")
        _ = client.execute_sql("CREATE SCHEMA raw_shopify_orders")
        module.copy_table(client, "shopify_orders_raw", "raw_shopify_orders", "orders")

    [migrated] = migrate_destination(
        pipeline.destination, SHOPIFY_RENAME, replace_current=True
    )

    assert migrated.replaced == {}
    assert fetch(pipeline, "select count(*) from raw_shopify_orders.orders") == [(2,)]


@pytest.mark.parametrize("warehouse", [duckdb_pipeline, ducklake])
def test_a_plan_says_what_a_migration_would_do_and_changes_nothing(
    tmp_path: Path, warehouse: Callable[[Path], Pipeline]
) -> None:
    legacy = seed_legacy(warehouse, tmp_path, "shopify_orders_raw")

    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)

    assert (plan.action, plan.reason) == ("migrate", None)
    assert (plan.legacy_rows["orders"], plan.legacy_rows["refunds"]) == (2, 1)
    assert plan.current_rows == {}

    _newer_order(pipeline_for(warehouse, tmp_path, "raw_shopify_orders"))
    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)

    assert plan.action == "conflict"
    assert "shopify_orders_raw" in (plan.reason or "")
    assert (plan.legacy_rows["orders"], plan.current_rows["orders"]) == (2, 1)
    assert {"shopify_orders_raw", "raw_shopify_orders"} <= schemata(legacy)
    assert "pipelines" not in schemata(legacy)

    _ = migrate_destination(legacy.destination, SHOPIFY_RENAME, replace_current=True)
    [plan] = plan_destination(legacy.destination, SHOPIFY_RENAME)

    assert (plan.action, plan.legacy_rows) == ("none", {})


def test_a_plan_says_why_a_migration_would_refuse(tmp_path: Path) -> None:
    pipeline = seed_legacy(duckdb_pipeline, tmp_path)
    with pipeline.sql_client() as client:
        _ = client.execute_sql(
            "CREATE VIEW shopify_orders_raw.recent AS "
            "SELECT * FROM shopify_orders_raw.orders"
        )

    [plan] = plan_destination(pipeline.destination, SHOPIFY_RENAME)

    assert plan.action == "refuse"
    assert "recent" in (plan.reason or "")


def test_settling_forgets_what_the_source_loaded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The dropped copy's days are gone, so nothing may still claim them:
    no coverage (ADR 0041) and no materialized day for a catch-up to trust."""
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env)
    _ = older_orders(env, "shopify_orders_raw")
    where = target(env, "shopify_orders")
    publish(where.source_pipeline("raw_shopify_orders"), "shopify_orders", NOW)
    publish(where.source_pipeline("raw_shopify_orders"), "klaviyo", NOW)
    what = owned(env, "shopify_orders")
    assert what is not None
    mine, other = dg.AssetKey(["raw", "shopify_orders", "orders"]), dg.AssetKey("x")
    with dg.instance_for_test() as instance:
        for key in (mine, other):
            instance.report_runless_asset_event(dg.AssetMaterialization(key))
        result = raw_upgrade.job.execute_in_process(
            run_config={
                "ops": {
                    raw_upgrade.OP_NAME: {
                        "config": {
                            "source": "shopify_orders",
                            "on_conflict": "keep_legacy",
                        }
                    }
                }
            },
            instance=instance,
            tags={EXCLUSIVE_RESOURCE: what.resource},
        )
        assert result.success
        assert instance.get_asset_keys() == [other]
    assert raw_rows(database, "select source from pipelines.coverage_records") == [
        ("klaviyo",)
    ]


def test_a_plan_lists_the_columns_an_interrupted_migration_would_still_add(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    _ = older_orders(env, "shopify_orders_raw")
    # Interrupted before it copied a table.
    with target(env, "shopify_orders").source_pipeline("x").sql_client() as client:
        module.append_ledger(client, renames_for_source("shopify_orders")[0], "started")
        _ = client.execute_sql("CREATE SCHEMA raw_shopify_orders")

    plan = plan_upgrade(env, "shopify_orders")

    assert [found.action for found in plan.migrations] == ["resume"]
    assert set(plan.add["orders"]) == set(DECLARED["shopify_orders"]["orders"]) - OLDER
