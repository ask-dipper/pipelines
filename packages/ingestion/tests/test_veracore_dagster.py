"""VeraCore in the reference Dagster consumer: one asset per table."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.veracore import JOB_NAME, build_definitions
from tests.client_files import client, listing
from tests.conftest import ThrottledAdapter
from tests.veracore_fakes import FakeVeraCore, environment, rows

LISTED = """\
sources:
  veracore:
    history_start: 2026-01-01
"""
SCHEDULED = LISTED + "    schedule: {refresh: daily}\n"
DATED = ("warehouse_orders", "packages", "canceled_orders")
SNAPSHOTS = ("offers", "inventory")


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "veracore", table])


def test_each_table_is_an_asset_and_offers_and_stock_are_snapshots(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(name) for name in (*DATED, *SNAPSHOTS)
    }
    assert {name for name in DATED if graph.get(key(name)).is_partitioned} == set(DATED)
    assert not any(graph.get(key(name)).is_partitioned for name in SNAPSHOTS)
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/exclusive-resource"] == "veracore"
    assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_day(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            partition_key="2026-01-02",
            asset_selection=[key(name) for name in DATED],
        )

    assert result.success
    packages = veracore.asked("api/GetPackages")
    assert packages[0]["request.startDate"] == "2026-01-02T00:00:00"
    assert veracore.asked("api/GetInventoryDetails") == []
    assert rows(tmp_path, "select pick_slip_id from raw_veracore.packages") == [
        ("902",)
    ]


def test_a_schedule_block_adds_a_daily_refresh(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = [
        schedule.name
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    ]

    assert schedules == ["veracore_refresh_schedule"]


def test_veracore_needs_its_listing_and_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/veracore.json").unlink()
    with pytest.raises(ValueError, match="veracore.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
