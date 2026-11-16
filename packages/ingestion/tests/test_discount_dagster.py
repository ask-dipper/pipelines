"""Dagster asset, job and schedule for the discount source."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import parse

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.defs.shopify_discounts import (
    SPEC,
    ShopifyDiscountsDltResource,
    build_definitions,
)
from analytics_ingestion.shopify.discount_source import (
    DiscountsRun,
    RunReport,
    load_discounts,
)
from tests.client_files import client
from tests.discount_fakes import FakeDiscountShop, basic_code, discount_settings
from tests.no_sleep import no_sleep

LISTED = parse(
    "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
    "warehouse: snowflake\nsources:\n  shopify_discounts:\n"
)
SHOPS: dict[str, FakeDiscountShop] = {}
CONFIG: dict[str, object] = {
    "start": "2026-10-01T00:00:00+00:00",
    "end": "2026-10-01T01:00:00+00:00",
}


class FakeDltDiscounts(ShopifyDiscountsDltResource):
    root: str

    def load(self, run: DiscountsRun) -> RunReport:
        return load_discounts(
            discount_settings(Path(self.root)),
            run,
            transport=SHOPS[self.root],
            sleeper=no_sleep,
        )


def launch(root: Path, config: dict[str, object]) -> dg.ExecuteInProcessResult:
    defs = build_definitions(LISTED)
    job = dg.Definitions(
        assets=defs.assets,
        jobs=defs.jobs,
        resources={"shopify_discounts": FakeDltDiscounts(root=str(root))},
    ).resolve_job_def(SPEC.job_name)
    with dg.instance_for_test() as instance:
        return job.execute_in_process(
            instance=instance,
            run_config={"ops": {SPEC.op_name: {"config": config}}},
            raise_on_error=False,
        )


def test_job_loads_a_sweep_and_reports_discounts_and_codes(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))
    broken = basic_code(2)
    del broken["discount"]["title"]  # pyright: ignore[reportIndexIssue]
    shop.add(broken)
    SHOPS[str(tmp_path)] = shop

    result = launch(tmp_path, {**CONFIG, "kind": "sweep"})

    assert result.success
    [event] = result.get_asset_materialization_events()
    metadata = event.materialization.metadata
    found = {key: metadata[key].value for key in ("discounts", "rejects", "codes")}
    assert found == {"discounts": 1, "rejects": 1, "codes": 2}
    checks = {c.check_name: c.passed for c in result.get_asset_check_evaluations()}
    assert checks == {"open_discount_rejects": False}


def test_bad_config_fails_without_retries(tmp_path: Path) -> None:
    SHOPS[str(tmp_path)] = FakeDiscountShop()
    result = launch(tmp_path, {**CONFIG, "kind": "lookback"})
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert "kind" in str(failure.step_failure_data.error)
    assert not any(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


DISCOUNTS = """\
sources:
  shopify_discounts:
    schedule:
      start: "2026-10-14T15:00:00+00:00"
"""
TICK = datetime(2026, 10, 15, 2, 15, 0, 250000, tzinfo=UTC)


@pytest.fixture
def config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> ClientConfig:
    return client(monkeypatch, tmp_path, DISCOUNTS)


def test_schedules_are_off_without_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    listed = client(monkeypatch, tmp_path, "sources:\n  shopify_discounts:\n")
    assert SPEC.schedules(listed) == []


def test_only_a_daily_refresh_is_scheduled(config: ClientConfig) -> None:
    [schedule] = SPEC.schedules(config)
    assert (schedule.name, schedule.cron_schedule) == (
        "shopify_discounts_dlt_refresh_schedule",
        "15 2 * * *",
    )
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    # Closing the context releases the instance Dagster binds to it.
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
        "kind": "refresh",
        "start": "2026-10-14T15:00:00+00:00",
        "end": "2026-10-15T02:15:00+00:00",
    }
