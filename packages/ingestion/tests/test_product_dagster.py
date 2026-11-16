"""Dagster asset, job and schedules for the product catalog source."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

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
from tests.dagster_runs import (
    WINDOW,
    Shops,
    launch,
    listed,
    shop_for,
    tick_config,
)
from tests.no_sleep import no_sleep
from tests.product_fakes import FakeCatalogShop, collection, product, product_settings


class FakeDltProducts(ShopifyProductsDltResource):
    root: str

    def load(self, run: ProductsRun) -> RunReport:
        return load_products(
            product_settings(Path(self.root)),
            run,
            transport=shop_for(self.root),
            sleeper=no_sleep,
        )


def test_job_loads_a_sweep_and_reports_both_entities(
    tmp_path: Path, shops: Shops
) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1))
    broken = collection(7, products=[1])
    del broken["handle"]
    shop.add(broken)
    shops[tmp_path] = shop

    result = launch(
        build_definitions(listed(SPEC.source)),
        SPEC.job_name,
        {SPEC.source: FakeDltProducts(root=str(tmp_path))},
        {**WINDOW, "kind": "sweep"},
    )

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
    configs = {name: tick_config(s, TICK, SPEC.op_name) for name, s in found.items()}
    window = {"start": "2026-10-14T15:00:00+00:00", "end": "2026-10-14T16:15:00+00:00"}
    assert configs == {
        "shopify_products_dlt_refresh_schedule": {"kind": "refresh", **window},
        "shopify_products_dlt_sweep_schedule": {"kind": "sweep", **window},
    }
