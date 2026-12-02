"""Discounts in the reference Dagster consumer: one asset per table,
discounts and codes partitioned by the day discounts were updated."""

from __future__ import annotations

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify import discount_source as shopify_discounts
from analytics_ingestion.shopify.discount_source import windowed
from tests.client_files import client, listing
from tests.discount_fakes import FakeDiscountShop, app_automatic, basic_code, code
from tests.duckdb_reads import raw_rows
from tests.no_sleep import no_sleep
from tests.source_environment import write_settings

JOB_NAME = "shopify_discounts_load"
build_definitions = for_source("shopify_discounts")

LISTED = "sources:\n  shopify_discounts:\n    history_start: 2026-09-01\n"
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"
DATED = ("discounts", "discount_codes")


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """The discounts' definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "shopify_discounts", table])


def test_each_table_is_an_asset_of_one_job_and_the_ids_a_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(name) for name in (*DATED, "discount_ids")
    }
    assert all(graph.get(key(name)).is_partitioned for name in DATED)
    assert not graph.get(key("discount_ids")).is_partitioned
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "shopify-discounts"
    assert job.tags["analytics/dataset"] == "raw_shopify_discounts"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_the_discounts_updated_that_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1, codes=[code(1), code(2)]))
    shop.add(app_automatic(2, updated="2026-10-02T00:30:00Z"))

    def fake() -> WindowedSource:
        return windowed(transport=shop, sleeper=no_sleep)

    monkeypatch.setattr(shopify_discounts, "windowed", fake)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance, partition_key="2026-10-01")

    assert result.success
    counts = {
        found.asset_key.path[-1]: found.metadata["dagster/row_count"].value
        for found in (
            event.materialization for event in result.get_asset_materialization_events()
        )
    }
    assert counts == {"discounts": 1, "discount_codes": 2, "discount_ids": 2}
    database = tmp_path / "state/shopify_discounts/local/shopify_discounts.duckdb"
    assert raw_rows(
        database, "select discount_id from raw_shopify_discounts.discounts"
    ) == [("gid://shopify/DiscountCodeNode/1",)]


def test_a_schedule_block_adds_a_daily_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = {
        schedule.name: schedule
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    }

    assert list(schedules) == ["shopify_discounts_refresh_schedule"]
    assert schedules["shopify_discounts_refresh_schedule"].default_status == (
        dg.DefaultScheduleStatus.STOPPED
    )


def test_discounts_need_their_listing_and_the_shopify_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/shopify.json").unlink()
    with pytest.raises(ValueError, match="shopify.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
