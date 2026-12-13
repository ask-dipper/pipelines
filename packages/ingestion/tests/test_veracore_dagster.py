"""VeraCore in the reference Dagster consumer: each connection is one VeraCore
system, a source of its own with one asset per table."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config.run_tags import CADENCES_ALLOWED

from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.kit import partitioned
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.dagster_runs import tick
from tests.duckdb_reads import raw_file
from tests.source_environment import SETTINGS, VERACORE_CONNECTION, write_settings
from tests.veracore_fakes import FakeVeraCore, rows

LISTED = """\
sources:
  veracore:
    a:
      history_start: 2026-01-01
    b:
      history_start: 2026-01-01
"""
DATED = ("orders", "warehouse_orders", "packages", "canceled_orders")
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
    return build_definitions(
        client(monkeypatch, tmp_path, body), env, sources=("veracore",)
    )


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
    assert not raw_file(tmp_path, "veracore.b").exists()


def test_a_refresh_faster_than_daily_leaves_stock_and_reports_to_the_daily_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    body = LISTED.replace(
        "a:\n      history_start: 2026-01-01",
        "a:\n      history_start: 2026-01-01\n"
        "      schedule: {refresh: every_5_minutes}",
    )
    loaded = definitions(monkeypatch, tmp_path, body)
    schedules = {
        timer.name: timer
        for timer in loaded.schedules or []
        if isinstance(timer, dg.ScheduleDefinition)
    }

    assert set(schedules) == {
        "veracore_a_refresh_schedule",
        "veracore_a_daily_audit_schedule",
    }
    refresh = schedules["veracore_a_refresh_schedule"]
    assert refresh.tags[CADENCES_ALLOWED] == (
        "every_5_minutes every_15_minutes every_30_minutes hourly daily weekly"
    )
    at = datetime(2026, 1, 5, 15, tzinfo=UTC)
    # VeraCore asks that stock be read once a day, after the day's orders,
    # and reports are slow: receipts wait for the audit with the snapshots.
    [live] = tick(refresh, at).requests
    assert live.asset_selection == [key("a", name) for name in DATED]
    [audit] = tick(schedules["veracore_a_daily_audit_schedule"], at).requests
    assert audit.asset_selection is None
