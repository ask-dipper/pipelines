"""Shopify orders in the reference Dagster consumer: orders partitioned by the
day they were updated, the order ID snapshot unpartitioned, and an
incremental refresh."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.incremental import READ_FROM
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify import order_source as shopify_orders
from analytics_ingestion.shopify.order_source import windowed
from tests.client_files import client, listing
from tests.duckdb_reads import raw_rows
from tests.no_sleep import no_sleep
from tests.shopify_fakes import FakeShop, order
from tests.source_environment import write_settings

JOB_NAME = "shopify_orders_load"
build_definitions = for_source("shopify_orders")

LISTED = "sources:\n  shopify_orders:\n    history_start: 2026-09-01\n"
SCHEDULED = LISTED + "    schedule: {refresh: every_5_minutes}\n"


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """The orders' definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "shopify_orders", table])


def test_orders_are_partitioned_by_day_and_their_ids_are_a_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {key("orders"), key("order_ids")}
    assert graph.get(key("orders")).is_partitioned
    assert not graph.get(key("order_ids")).is_partitioned
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "shopify-orders"
    assert job.tags["analytics/dataset"] == "raw_shopify_orders"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_ci_loads_listed_orders_without_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """CI loads no source, so a client.yaml listing orders loads there with no
    settings file; a load would refuse the ci target."""
    env = {"ANALYTICS_ENVIRONMENT": "ci"}
    loaded = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
    assert loaded.resolve_job_def(JOB_NAME)


def test_a_run_of_one_day_loads_that_days_orders(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeShop()
    shop.add(order(1, updated="2026-10-01T12:00:00Z"))
    shop.add(order(2, updated="2026-10-02T12:00:00Z"))

    def fake() -> WindowedSource:
        return windowed(transport=shop, sleeper=no_sleep)

    monkeypatch.setattr(shopify_orders, "windowed", fake)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance, partition_key="2026-10-01")

    assert result.success
    database = tmp_path / "state/shopify_orders/local/shopify_orders.duckdb"
    assert raw_rows(database, "select order_id from raw_shopify_orders.orders") == [
        ("gid://shopify/Order/1",)
    ]
    assert raw_rows(database, "select count(*) from raw_shopify_orders.order_ids") == [
        (2,)
    ]


def test_a_schedule_block_adds_an_incremental_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    [schedule] = list(definitions(monkeypatch, tmp_path, SCHEDULED).schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.name == "shopify_orders_refresh_schedule"
    assert str(schedule.cron_schedule).endswith("/5 * * * *")

    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=datetime.now(UTC)
        ) as context,
    ):
        [request] = schedule.evaluate_tick(context).run_requests or []

    # Nothing was read today, so the first refresh reads every table.
    assert request.asset_selection is None
    assert READ_FROM not in request.tags


def test_orders_need_their_listing_and_the_shopify_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/shopify.json").unlink()
    with pytest.raises(ValueError, match="shopify.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
