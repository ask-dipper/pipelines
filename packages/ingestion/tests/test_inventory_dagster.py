"""Dagster asset, job and schedule for the inventory source."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.shopify_inventory import (
    SPEC,
    ShopifyInventoryDltResource,
    build_definitions,
)
from analytics_ingestion.shopify.inventory_source import (
    InventoryRun,
    RunReport,
    load_inventory,
)
from tests.client_files import client
from tests.dagster_runs import (
    WINDOW,
    Shops,
    launch,
    listed,
    shop_for,
    tick,
)
from tests.inventory_fakes import FakeInventoryShop, inventory_settings, level, location
from tests.no_sleep import no_sleep


class FakeDltInventory(ShopifyInventoryDltResource):
    root: str

    def load(self, run: InventoryRun) -> RunReport:
        return load_inventory(
            inventory_settings(Path(self.root)),
            run,
            transport=shop_for(self.root),
            sleeper=no_sleep,
        )


def test_job_sweeps_and_checks_each_entity(tmp_path: Path, shops: Shops) -> None:
    broken = level(1, 1)
    del broken["isActive"]
    shops[tmp_path] = FakeInventoryShop(
        locations=[location(1)], levels=[broken, level(2, 1)]
    )

    result = launch(
        build_definitions(listed(SPEC.source)),
        SPEC.job_name,
        {SPEC.source: FakeDltInventory(root=str(tmp_path))},
        WINDOW,
    )

    assert result.success
    [event] = result.get_asset_materialization_events()
    metadata = event.materialization.metadata
    found = {
        key: metadata[key].value
        for key in (
            "kind",
            "locations_versions",
            "inventoryLevels_records",
            "inventoryLevels_rejects",
        )
    }
    assert found == {
        "kind": "sweep",
        "locations_versions": 1,
        "inventoryLevels_records": 1,
        "inventoryLevels_rejects": 1,
    }
    checks = {c.check_name: c.passed for c in result.get_asset_check_evaluations()}
    assert checks == {
        "open_location_rejects": True,
        "open_inventory_item_rejects": True,
        "open_inventory_level_rejects": False,
        "open_inventory_transfer_rejects": True,
        "open_inventory_shipment_rejects": True,
    }


INVENTORY = """\
sources:
  shopify_inventory:
    schedule:
      start: "2026-10-14T15:00:00+00:00"
"""
TICK = datetime(2026, 10, 14, 16, 15, 0, 250000, tzinfo=UTC)


def test_one_stopped_sweep_schedule_with_a_settable_cron(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    [schedule] = SPEC.schedules(client(monkeypatch, tmp_path, INVENTORY))
    assert (schedule.name, schedule.cron_schedule, schedule.default_status) == (
        "shopify_inventory_dlt_sweep_schedule",
        "15 * * * *",
        dg.DefaultScheduleStatus.STOPPED,
    )
    [request] = tick(schedule, TICK).requests
    assert request.run_config["ops"][SPEC.op_name]["config"] == {
        "kind": "sweep",
        "start": "2026-10-14T15:00:00+00:00",
        "end": "2026-10-14T16:15:00+00:00",
    }
    assert request.tags["dagster/priority"] == "10"

    hourly = INVENTORY + '      refresh: "0 */4 * * *"\n'
    [schedule] = SPEC.schedules(client(monkeypatch, tmp_path, hourly))
    assert schedule.cron_schedule == "0 */4 * * *"
