"""Dagster asset, job and schedule for the inventory source."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import parse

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
from tests.inventory_fakes import FakeInventoryShop, inventory_settings, level, location
from tests.no_sleep import no_sleep

LISTED = parse(
    "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
    "warehouse: snowflake\nsources:\n  shopify_inventory:\n"
)
SHOPS: dict[str, FakeInventoryShop] = {}
CONFIG: dict[str, object] = {
    "start": "2026-10-01T00:00:00+00:00",
    "end": "2026-10-01T01:00:00+00:00",
}


class FakeDltInventory(ShopifyInventoryDltResource):
    root: str

    def load(self, run: InventoryRun) -> RunReport:
        return load_inventory(
            inventory_settings(Path(self.root)),
            run,
            transport=SHOPS[self.root],
            sleeper=no_sleep,
        )


def launch(root: Path, config: dict[str, object]) -> dg.ExecuteInProcessResult:
    defs = build_definitions(LISTED)
    job = dg.Definitions(
        assets=defs.assets,
        jobs=defs.jobs,
        resources={"shopify_inventory": FakeDltInventory(root=str(root))},
    ).resolve_job_def(SPEC.job_name)
    with dg.instance_for_test() as instance:
        return job.execute_in_process(
            instance=instance,
            run_config={"ops": {SPEC.op_name: {"config": config}}},
            raise_on_error=False,
        )


def test_job_sweeps_and_checks_each_entity(tmp_path: Path) -> None:
    broken = level(1, 1)
    del broken["isActive"]
    SHOPS[str(tmp_path)] = FakeInventoryShop(
        locations=[location(1)], levels=[broken, level(2, 1)]
    )

    result = launch(tmp_path, CONFIG)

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


def test_a_kind_other_than_sweep_fails_without_retries(tmp_path: Path) -> None:
    SHOPS[str(tmp_path)] = FakeInventoryShop()
    result = launch(tmp_path, {**CONFIG, "kind": "refresh"})
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "kind" in str(failure.step_failure_data.error)
    assert not any(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


INVENTORY = """\
sources:
  shopify_inventory:
    schedule:
      start: "2026-10-14T15:00:00+00:00"
"""
TICK = datetime(2026, 10, 14, 16, 15, 0, 250000, tzinfo=UTC)


def test_schedule_is_off_without_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    listed = client(monkeypatch, tmp_path, "sources:\n  shopify_inventory:\n")
    assert SPEC.schedules(listed) == []


def test_one_stopped_sweep_schedule_with_a_settable_cron(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    [schedule] = SPEC.schedules(client(monkeypatch, tmp_path, INVENTORY))
    assert (schedule.name, schedule.cron_schedule, schedule.default_status) == (
        "shopify_inventory_dlt_sweep_schedule",
        "15 * * * *",
        dg.DefaultScheduleStatus.STOPPED,
    )
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=TICK
        ) as context,
    ):
        [request] = cast(
            list[dg.RunRequest], schedule.evaluate_tick(context).run_requests
        )  # pyright: ignore[reportAny]
    assert request.run_config["ops"][SPEC.op_name]["config"] == {
        "kind": "sweep",
        "start": "2026-10-14T15:00:00+00:00",
        "end": "2026-10-14T16:15:00+00:00",
    }
    assert request.tags["dagster/priority"] == "10"

    hourly = INVENTORY + '      refresh: "0 */4 * * *"\n'
    [schedule] = SPEC.schedules(client(monkeypatch, tmp_path, hourly))
    assert schedule.cron_schedule == "0 */4 * * *"
