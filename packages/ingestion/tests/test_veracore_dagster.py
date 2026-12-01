"""VeraCore in the reference Dagster consumer: each connection is one VeraCore
system, a source of its own with one asset per table."""

from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit import partitioned
from analytics_ingestion.veracore.source import source
from tests.client_files import client, listing
from tests.conftest import ThrottledAdapter
from tests.source_environment import SETTINGS, VERACORE_CONNECTION, write_settings
from tests.veracore_fakes import FakeVeraCore, rows

build_definitions = for_source("veracore")

LISTED = """\
sources:
  veracore:
    a:
      history_start: 2026-01-01
    b:
      history_start: 2026-01-01
"""
SCHEDULED = LISTED + "      schedule: {refresh: daily}\n"
DATED = ("warehouse_orders", "packages", "canceled_orders")
SNAPSHOTS = ("offers", "inventory")
FIXTURE = SETTINGS[f"veracore_{VERACORE_CONNECTION}"]


def environment(tmp_path: Path) -> dict[str, str]:
    """Settings files for systems ``a`` and ``b``, which share a host."""
    return write_settings(
        tmp_path,
        {
            "veracore_a": {**FIXTURE, "system_id": "SYSTMA", "username": "user-a"},
            "veracore_b": {**FIXTURE, "system_id": "SYSTMB", "username": "user-b"},
        },
    )


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(connection: str, table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "veracore", connection, table])


def run(loaded: dg.Definitions, connection: str) -> dg.ExecuteInProcessResult:
    """One day of connection ``connection``'s dated tables."""
    job = loaded.resolve_job_def(f"veracore_{connection}_load")
    with dg.instance_for_test() as instance:
        return job.execute_in_process(
            instance=instance,
            partition_key="2026-01-02",
            asset_selection=[key(connection, name) for name in DATED],
            raise_on_error=False,
        )


def test_each_connection_has_its_own_assets_job_and_tag(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key(connection, name)
        for connection in ("a", "b")
        for name in (*DATED, *SNAPSHOTS)
    }
    for connection in ("a", "b"):
        assert all(graph.get(key(connection, name)).is_partitioned for name in DATED)
        assert not any(
            graph.get(key(connection, name)).is_partitioned for name in SNAPSHOTS
        )
        job = loaded.resolve_job_def(f"veracore_{connection}_load")
        assert job.tags[EXCLUSIVE_RESOURCE] == f"veracore-{connection}"
        assert job.tags.get("analytics/startable") == "true"
    assert not loaded.schedules


def test_each_connection_signs_in_as_its_own_user_and_loads_its_own_dataset(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    loaded = definitions(monkeypatch, tmp_path)

    assert run(loaded, "a").success
    assert run(loaded, "b").success

    assert [(login["userName"], login["systemId"]) for login in veracore.logins] == [
        ("user-a", "SYSTMA"),
        ("user-b", "SYSTMB"),
    ]
    for connection in ("a", "b"):
        assert rows(
            tmp_path,
            f"select pick_slip_id from raw_veracore_{connection}.packages",
            connection,
        ) == [("902",)]
    env = environment(tmp_path)
    names = {source(name).pipeline(env).pipeline_name for name in ("a", "b")}
    assert len(names) == 2


def test_a_refused_sign_in_fails_only_that_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.refused = {"SYSTMB"}
    # A refused sign-in fails at once rather than after the load's retries.
    monkeypatch.setattr(partitioned, "RETRY", dg.RetryPolicy(max_retries=0))
    loaded = definitions(monkeypatch, tmp_path)

    failed = run(loaded, "b")
    assert not failed.success
    assert "VeraCore sign-in failed: Invalid login" in str(
        failed.get_step_failure_events()[0].event_specific_data
    )
    assert run(loaded, "a").success
    assert not (tmp_path / "state/b/local/b.duckdb").exists()


def test_a_schedule_block_adds_a_refresh_for_its_connection(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedules = [
        schedule.name
        for schedule in definitions(monkeypatch, tmp_path, SCHEDULED).schedules or []
        if isinstance(schedule, dg.ScheduleDefinition)
    ]

    assert schedules == ["veracore_b_refresh_schedule"]


def test_a_connection_needs_its_listing_and_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(listing(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets/veracore_b.json").unlink()
    with pytest.raises(ValueError, match="veracore_b.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
