"""Customers in the reference Dagster consumer: one asset per table,
customers partitioned by the day they were updated."""

from __future__ import annotations

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify import customer_source as shopify_customers
from analytics_ingestion.shopify.customer_model import ApprovedMetafields
from analytics_ingestion.shopify.customer_source import windowed
from tests.client_files import client, listing
from tests.customer_fakes import FakeCustomerShop, customer, metafield
from tests.duckdb_reads import raw_rows
from tests.no_sleep import no_sleep
from tests.source_environment import write_settings

JOB_NAME = "shopify_customers_load"
build_definitions = for_source("shopify_customers")

LISTED = (
    "sources:\n  shopify_customers:\n    history_start: 2026-09-01\n"
    "    approved_metafields: [{namespace: custom, key: birthday}]\n"
)
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"
SNAPSHOTS = ("customer_ids", "customer_field_access")


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """The customers' definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "shopify_customers", table])


def test_each_table_is_an_asset_of_one_job_and_the_snapshots_unpartitioned(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(name) for name in ("customers", *SNAPSHOTS)
    }
    assert graph.get(key("customers")).is_partitioned
    assert not any(graph.get(key(name)).is_partitioned for name in SNAPSHOTS)
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "shopify-customers"
    assert job.tags["analytics/dataset"] == "raw_shopify_customers"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_days_customers_with_approved_metafields(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1, metafields=[metafield(1), metafield(2, key="secret")]))
    shop.add(customer(2, updated="2026-10-02T00:30:00Z"))
    passed: list[tuple[bool, ApprovedMetafields]] = []

    def fake(
        collect_tax_id: bool, approved_metafields: ApprovedMetafields
    ) -> WindowedSource:
        passed.append((collect_tax_id, approved_metafields))
        return windowed(
            collect_tax_id, approved_metafields, transport=shop, sleeper=no_sleep
        )

    monkeypatch.setattr(shopify_customers, "windowed", fake)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance, partition_key="2026-10-01")

    assert result.success
    assert passed == [(False, frozenset({("custom", "birthday")}))]
    counts = {
        found.asset_key.path[-1]: found.metadata["dagster/row_count"].value
        for found in (
            event.materialization for event in result.get_asset_materialization_events()
        )
    }
    assert counts["customers"] == 1
    assert counts["customer_ids"] == 2
    database = tmp_path / "state/shopify_customers/local/shopify_customers.duckdb"
    assert raw_rows(
        database, "select key from raw_shopify_customers.customers__metafields"
    ) == [("birthday",)]


def test_a_schedule_block_adds_a_daily_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert list(schedules) == ["shopify_customers_refresh_schedule"]
    assert schedules["shopify_customers_refresh_schedule"].default_status == (
        dg.DefaultScheduleStatus.STOPPED
    )


def test_customers_need_their_listing_and_the_shopify_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/shopify.json").unlink()
    with pytest.raises(ValueError, match="shopify.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
