"""Dagster asset, job and schedules for the product catalog source."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import parse

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.defs.shopify_products import (
    SPEC,
    ShopifyProductsDltResource,
    build_definitions,
)
from analytics_ingestion.shopify.product_source import (
    ProductsRun,
    RunReport,
    load_products,
)
from tests.client_files import client
from tests.no_sleep import no_sleep
from tests.product_fakes import FakeCatalogShop, collection, product, product_settings

LISTED = parse(
    "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
    "warehouse: snowflake\nsources:\n  shopify_products:\n"
)
SHOPS: dict[str, FakeCatalogShop] = {}
CONFIG: dict[str, object] = {
    "start": "2026-10-01T00:00:00+00:00",
    "end": "2026-10-01T01:00:00+00:00",
}


class FakeDltProducts(ShopifyProductsDltResource):
    root: str

    def load(self, run: ProductsRun) -> RunReport:
        return load_products(
            product_settings(Path(self.root)),
            run,
            transport=SHOPS[self.root],
            sleeper=no_sleep,
        )


def launch(root: Path, config: dict[str, object]) -> dg.ExecuteInProcessResult:
    defs = build_definitions(LISTED)
    job = dg.Definitions(
        assets=defs.assets,
        jobs=defs.jobs,
        resources={"shopify_products": FakeDltProducts(root=str(root))},
    ).resolve_job_def(SPEC.job_name)
    with dg.instance_for_test() as instance:
        return job.execute_in_process(
            instance=instance,
            run_config={"ops": {SPEC.op_name: {"config": config}}},
            raise_on_error=False,
        )


def test_job_loads_a_sweep_and_reports_both_entities(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1))
    broken = collection(7, products=[1])
    del broken["handle"]
    shop.add(broken)
    SHOPS[str(tmp_path)] = shop

    result = launch(tmp_path, {**CONFIG, "kind": "sweep"})

    assert result.success
    [event] = result.get_asset_materialization_events()
    metadata = event.materialization.metadata
    found = {
        key: metadata[key].value
        for key in ("products", "collections", "collection_rejects", "publications")
    }
    assert found == {
        "products": 1,
        "collections": 0,
        "collection_rejects": 1,
        "publications": 1,
    }
    checks = {c.check_name: c.passed for c in result.get_asset_check_evaluations()}
    assert checks == {"open_product_rejects": True, "open_collection_rejects": False}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"kind": "lookback"}, "kind"),
        # Only orders read with concurrent workers.
        ({"workers": 2}, "workers"),
    ],
)
def test_bad_config_fails_without_retries(
    tmp_path: Path, change: dict[str, object], message: str
) -> None:
    SHOPS[str(tmp_path)] = FakeCatalogShop()
    result = launch(tmp_path, {**CONFIG, **change})
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    assert message in str(failure.step_failure_data.error)
    assert not any(e.event_type_value == "STEP_UP_FOR_RETRY" for e in result.all_events)


PRODUCTS = """\
sources:
  shopify_products:
    schedule:
      start: "2026-10-14T15:00:00+00:00"
"""
TICK = datetime(2026, 10, 14, 16, 15, 0, 250000, tzinfo=UTC)


@pytest.fixture
def config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> ClientConfig:
    return client(monkeypatch, tmp_path, PRODUCTS)


def test_schedules_are_off_without_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    listed = client(monkeypatch, tmp_path, "sources:\n  shopify_products:\n")
    assert SPEC.schedules(listed) == []


def test_refresh_and_sweep_start_stopped_without_a_reconcile(
    config: ClientConfig,
) -> None:
    found = {s.name: s for s in SPEC.schedules(config)}
    assert {name: s.cron_schedule for name, s in found.items()} == {
        "shopify_products_dlt_refresh_schedule": "5 * * * *",
        "shopify_products_dlt_sweep_schedule": "45 1 * * *",
    }
    assert {s.default_status for s in found.values()} == {
        dg.DefaultScheduleStatus.STOPPED
    }
    # Closing the context releases the instance Dagster binds to it.
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=TICK
        ) as context,
    ):
        configs = {
            name: cast(list[dg.RunRequest], s.evaluate_tick(context).run_requests)[  # pyright: ignore[reportAny]
                0
            ].run_config["ops"][SPEC.op_name]["config"]
            for name, s in found.items()
        }
    window = {"start": "2026-10-14T15:00:00+00:00", "end": "2026-10-14T16:15:00+00:00"}
    assert configs == {
        "shopify_products_dlt_refresh_schedule": {"kind": "refresh", **window},
        "shopify_products_dlt_sweep_schedule": {"kind": "sweep", **window},
    }
