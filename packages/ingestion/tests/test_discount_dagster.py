"""Dagster asset, job and schedule for the discount source."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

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
from tests.dagster_runs import (
    WINDOW,
    Shops,
    launch,
    listed,
    shop_for,
    tick_config,
)
from tests.discount_fakes import FakeDiscountShop, basic_code, discount_settings
from tests.no_sleep import no_sleep


class FakeDltDiscounts(ShopifyDiscountsDltResource):
    root: str

    def load(self, run: DiscountsRun) -> RunReport:
        return load_discounts(
            discount_settings(Path(self.root)),
            run,
            transport=shop_for(self.root),
            sleeper=no_sleep,
        )


def test_job_loads_a_sweep_and_reports_discounts_and_codes(
    tmp_path: Path, shops: Shops
) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))
    broken = basic_code(2)
    del broken["discount"]["title"]  # pyright: ignore[reportIndexIssue]
    shop.add(broken)
    shops[tmp_path] = shop

    result = launch(
        build_definitions(listed(SPEC.source)),
        SPEC.job_name,
        {SPEC.source: FakeDltDiscounts(root=str(tmp_path))},
        {**WINDOW, "kind": "sweep"},
    )

    assert result.success
    [event] = result.get_asset_materialization_events()
    metadata = event.materialization.metadata
    found = {key: metadata[key].value for key in ("discounts", "rejects", "codes")}
    assert found == {"discounts": 1, "rejects": 1, "codes": 2}
    checks = {c.check_name: c.passed for c in result.get_asset_check_evaluations()}
    assert checks == {"open_discount_rejects": False}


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


def test_only_a_daily_refresh_is_scheduled(config: ClientConfig) -> None:
    [schedule] = SPEC.schedules(config)
    assert (schedule.name, schedule.cron_schedule) == (
        "shopify_discounts_dlt_refresh_schedule",
        "15 2 * * *",
    )
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert tick_config(schedule, TICK, SPEC.op_name) == {
        "kind": "refresh",
        "start": "2026-10-14T15:00:00+00:00",
        "end": "2026-10-15T02:15:00+00:00",
    }
