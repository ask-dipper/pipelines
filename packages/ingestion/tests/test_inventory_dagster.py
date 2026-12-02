"""Shopify inventory in the reference Dagster consumer: one unpartitioned
asset per snapshot table."""

from __future__ import annotations

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify import inventory_source as shopify_inventory
from analytics_ingestion.shopify.inventory_source import windowed
from tests.client_files import client, listing
from tests.duckdb_reads import raw_count
from tests.inventory_fakes import FakeInventoryShop, level, location
from tests.no_sleep import no_sleep
from tests.source_environment import write_settings

JOB_NAME = "shopify_inventory_load"
build_definitions = for_source("shopify_inventory")

LISTED = "sources:\n  shopify_inventory:\n"
SCHEDULED = "sources:\n  shopify_inventory: {schedule: {refresh: hourly}}\n"
TABLES = (
    "locations",
    "inventory_items",
    "inventory_levels",
    "inventory_transfers",
    "inventory_shipments",
)


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """Inventory's definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "shopify_inventory", table])


def test_each_table_is_an_unpartitioned_asset_of_one_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {key(name) for name in TABLES}
    assert not any(graph.get(key(name)).is_partitioned for name in TABLES)
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "shopify-inventory"
    assert job.tags["analytics/dataset"] == "raw_shopify_inventory"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_replaces_the_tables_it_selects(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeInventoryShop(locations=[location(1)], levels=[level(1, 1), level(2, 1)])

    def fake() -> WindowedSource:
        return windowed(transport=shop, sleeper=no_sleep)

    monkeypatch.setattr(shopify_inventory, "windowed", fake)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance, asset_selection=[key("inventory_levels")]
        )

    assert result.success
    counts = {
        found.asset_key.path[-1]: found.metadata["dagster/row_count"].value
        for found in (
            event.materialization for event in result.get_asset_materialization_events()
        )
    }
    assert counts == {"inventory_levels": 2}
    database = tmp_path / "state/shopify_inventory/local/shopify_inventory.duckdb"
    assert raw_count(database, "raw_shopify_inventory.inventory_levels") == 2
    assert "inventoryTransfers" not in shop.calls


def test_a_schedule_block_adds_a_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert list(schedules) == ["shopify_inventory_refresh_schedule"]
    cron = str(schedules["shopify_inventory_refresh_schedule"].cron_schedule)
    assert cron.endswith("* * * *")


def test_inventory_needs_its_listing_and_the_shopify_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/shopify.json").unlink()
    with pytest.raises(ValueError, match="shopify.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
