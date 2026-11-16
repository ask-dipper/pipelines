"""Dagster jobs and schedules for the dlt-native orders source (ADR 0024)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import parse

from analytics_ingestion.client import ClientConfig, ConfigError
from analytics_ingestion.defs.shopify_orders import (
    HISTORY_JOB_NAME,
    HISTORY_OP_NAME,
    RECONCILE_JOB_NAME,
    SPEC,
    ShopifyOrdersDltResource,
    build_definitions,
    build_history_job,
)
from analytics_ingestion.shopify.dagster import reject_check
from analytics_ingestion.shopify.reconcile import ReconcileReport, reconcile
from analytics_ingestion.shopify.source import OrdersRun, RunReport, load_orders
from tests.client_files import client
from tests.no_sleep import no_sleep
from tests.shopify_fakes import FakeShop, order, settings

LISTED = parse(
    "version: 1\nclient: fixture\nreporting_time_zone: UTC\n"
    "warehouse: snowflake\nsources:\n  shopify_orders:\n"
)
SHOPS: dict[str, FakeShop] = {}
CONFIG: dict[str, object] = {
    "kind": "lookback",
    "start": "2026-10-01T00:00:00+00:00",
    "end": "2026-10-01T01:00:00+00:00",
    "workers": 2,
}


class FakeDltOrders(ShopifyOrdersDltResource):
    root: str

    def load(self, run: OrdersRun) -> RunReport:
        return load_orders(
            settings(Path(self.root)),
            run,
            transport=SHOPS[self.root],
            sleeper=no_sleep,
        )

    def reconcile(self, run_id: str) -> ReconcileReport:
        return reconcile(
            settings(Path(self.root)), run_id, SHOPS[self.root], sleeper=no_sleep
        )


def launch(
    root: Path, config: dict[str, object], name: str = SPEC.job_name
) -> dg.ExecuteInProcessResult:
    defs = build_definitions(LISTED)
    job = dg.Definitions(
        assets=defs.assets,
        jobs=defs.jobs,
        resources={"shopify_orders": FakeDltOrders(root=str(root))},
    ).resolve_job_def(name)
    op = job.graph.node_names()[0]
    with dg.instance_for_test() as instance:
        return job.execute_in_process(
            instance=instance,
            run_config={"ops": {op: {"config": config}}},
            raise_on_error=False,
        )


def test_job_loads_the_window_and_reports_counts(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated="2026-10-01T00:10:00Z"))
    shop.add(order(2, updated="2026-10-01T00:20:00Z"))
    SHOPS[str(tmp_path)] = shop

    result = launch(tmp_path, CONFIG)

    assert result.success
    [materialization] = result.get_asset_materialization_events()
    metadata = materialization.materialization.metadata
    assert metadata["orders"].value == 2
    assert metadata["kind"].value == "lookback"
    assert metadata["workers"].value == 2
    [check] = result.get_asset_check_evaluations()
    assert (check.check_name, check.passed) == ("open_rejects", True)


def test_reconcile_job_marks_deletions_and_fails_its_check_on_gaps(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    shop.add(order(1))
    shop.add(order(2))
    SHOPS[str(tmp_path)] = shop
    assert launch(tmp_path, {**CONFIG, "kind": "refresh"}).success
    del shop.orders["gid://shopify/Order/2"]
    # Another month: a deletion and a gap in one month cancel in the counts.
    shop.add(order(3, created="2026-08-01T00:00:00Z", updated="2026-08-01T00:00:00Z"))

    result = launch(tmp_path, {}, RECONCILE_JOB_NAME)

    assert result.success
    [materialization] = result.get_asset_materialization_events()
    metadata = materialization.materialization.metadata
    assert (metadata["confirmed"].value, metadata["source_only"].value) == (1, 1)
    [check] = result.get_asset_check_evaluations()
    assert (check.check_name, check.passed) == ("counts_match", False)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        # Reloading by creation date is the weekly history job's.
        ({"kind": "reextract"}, "kind"),
        ({"end": "2026-10-01T01:00:00"}, "UTC offset"),
        ({"start": "2026-10-01T00:00:00.5+00:00"}, "whole seconds"),
    ],
)
def test_bad_config_fails_without_retries(
    tmp_path: Path, change: dict[str, object], message: str
) -> None:
    SHOPS[str(tmp_path)] = FakeShop()
    result = launch(tmp_path, {**CONFIG, **change})
    assert not result.success
    failure = next(
        event for event in result.all_events if event.event_type_value == "STEP_FAILURE"
    )
    assert message in str(failure.step_failure_data.error)
    assert not any(
        event.event_type_value == "STEP_UP_FOR_RETRY" for event in result.all_events
    )


def test_writers_share_one_exclusive_resource(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    jobs = build_definitions(client(monkeypatch, tmp_path, HISTORY)).jobs or []
    assert HISTORY_JOB_NAME in {job.name for job in jobs}
    resources = {str((job.tags or {})["analytics/exclusive-resource"]) for job in jobs}
    assert resources == {"shopify-orders"}


ORDERS = """\
sources:
  shopify_orders:
    schedule:
      start: "2026-10-14T15:00:00+00:00"
      refresh: "*/15 9-16 * * *"
"""
TICK = datetime(2026, 10, 14, 16, 15, 0, 250000, tzinfo=UTC)
# A Thursday; history weeks start on the Monday before, 2026-10-05.
HISTORY = ORDERS + '    history_start: "2026-10-08T12:00:00+00:00"\n'


@pytest.fixture
def config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> ClientConfig:
    return client(monkeypatch, tmp_path, ORDERS, zone="America/New_York")


def tick(
    schedule: dg.ScheduleDefinition, instance: dg.DagsterInstance
) -> tuple[list[dg.RunRequest], str | None]:
    context = dg.build_schedule_context(
        instance=instance, scheduled_execution_time=TICK
    )
    # ScheduleExecutionData is not exported, so its fields are untyped here.
    data = schedule.evaluate_tick(context)  # pyright: ignore[reportAny]
    requests = cast(list[dg.RunRequest], data.run_requests or [])  # pyright: ignore[reportAny]
    return requests, data.skip_message


def schedules(config: ClientConfig) -> dict[str, dg.ScheduleDefinition]:
    return {schedule.name: schedule for schedule in SPEC.schedules(config)}


def test_schedules_are_off_without_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    listed = client(monkeypatch, tmp_path, "sources:\n  shopify_orders:\n")
    assert SPEC.schedules(listed) == []


def test_schedules_start_stopped(config: ClientConfig) -> None:
    assert {schedule.default_status for schedule in SPEC.schedules(config)} == {
        dg.DefaultScheduleStatus.STOPPED
    }


def test_refresh_follows_the_refresh_cadence_from_the_start(
    config: ClientConfig,
) -> None:
    schedule = schedules(config)["shopify_orders_dlt_refresh_schedule"]
    assert schedule.job_name == SPEC.job_name
    assert schedule.cron_schedule == "*/15 9-16 * * *"
    assert schedule.execution_timezone == "America/New_York"
    with dg.instance_for_test() as instance:
        [request], _ = tick(schedule, instance)
    assert request.run_config["ops"] == {
        SPEC.op_name: {
            "config": {
                "kind": "refresh",
                "start": "2026-10-14T15:00:00+00:00",
                "end": "2026-10-14T16:15:00+00:00",
                "workers": 4,
            }
        }
    }
    assert request.tags["dagster/priority"] == "10"


def test_refresh_keeps_the_toolkit_cron_without_an_override(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    body = ORDERS.replace('      refresh: "*/15 9-16 * * *"\n', "")
    config = client(monkeypatch, tmp_path, body)
    schedule = schedules(config)["shopify_orders_dlt_refresh_schedule"]
    assert schedule.cron_schedule == "*/5 * * * *"


def test_refresh_workers_can_be_set(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, ORDERS + "    refresh_workers: 2\n")
    schedule = schedules(config)["shopify_orders_dlt_refresh_schedule"]
    with dg.instance_for_test() as instance:
        [request], _ = tick(schedule, instance)
    assert request.run_config["ops"][SPEC.op_name]["config"]["workers"] == 2


def test_refresh_skips_while_a_dlt_run_is_active(config: ClientConfig) -> None:
    schedule = schedules(config)["shopify_orders_dlt_refresh_schedule"]
    with dg.instance_for_test() as instance:
        instance.add_run(
            dg.DagsterRun(
                job_name=SPEC.job_name,
                run_id="busy",
                status=dg.DagsterRunStatus.STARTED,
            )
        )
        requests, skipped = tick(schedule, instance)
    assert not requests
    assert "dlt" in (skipped or "")


def test_lookback_rereads_the_last_26_hours_nightly(config: ClientConfig) -> None:
    schedule = schedules(config)["shopify_orders_dlt_lookback_schedule"]
    assert (schedule.job_name, schedule.cron_schedule) == (SPEC.job_name, "15 0 * * *")
    with dg.instance_for_test() as instance:
        instance.add_run(
            dg.DagsterRun(
                job_name=SPEC.job_name,
                run_id="busy",
                status=dg.DagsterRunStatus.STARTED,
            )
        )
        # Queued behind a refresh rather than skipped: it runs once a night.
        [request], _ = tick(schedule, instance)
    assert request.run_config["ops"][SPEC.op_name]["config"] == {
        "kind": "lookback",
        "start": "2026-10-13T14:15:00+00:00",
        "end": "2026-10-14T16:15:00+00:00",
        "workers": 4,
    }
    assert int(request.tags["dagster/priority"]) < 10


def test_reconcile_runs_weekly(config: ClientConfig) -> None:
    schedule = schedules(config)["shopify_orders_reconcile_counts_schedule"]
    assert schedule.job_name == RECONCILE_JOB_NAME
    assert schedule.cron_schedule == "0 7 * * 0"
    with dg.instance_for_test() as instance:
        [request], _ = tick(schedule, instance)
    assert int(request.tags["dagster/priority"]) < 10


def test_every_schedule_runs_in_the_reporting_time_zone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, ORDERS, zone="Europe/London")
    assert {s.execution_timezone for s in SPEC.schedules(config)} == {"Europe/London"}


def test_an_invalid_refresh_cron_names_the_setting(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    body = ORDERS.replace("*/15 9-16 * * *", "99 * * * *")
    config = client(monkeypatch, tmp_path, body)
    with pytest.raises(
        ConfigError, match=r"sources\.shopify_orders\.schedule\.refresh"
    ):
        _ = SPEC.schedules(config)


def test_open_rejects_warn_and_fail_after_a_day() -> None:
    now = datetime(2026, 10, 2, tzinfo=UTC)
    report = RunReport("run", "refresh")
    assert reject_check(report, now).passed
    report.open_rejects, report.oldest_open_reject = 2, now - timedelta(hours=23)
    warning = reject_check(report, now)
    assert (warning.passed, warning.severity) == (False, dg.AssetCheckSeverity.WARN)
    report.oldest_open_reject = now - timedelta(hours=25)
    failure = reject_check(report, now)
    assert (failure.passed, failure.severity) == (False, dg.AssetCheckSeverity.ERROR)


def test_history_is_off_without_history_start(config: ClientConfig) -> None:
    assert build_history_job(config) is None
    with pytest.raises(dg.DagsterInvariantViolationError):
        _ = build_definitions(config).resolve_job_def(HISTORY_JOB_NAME)


def test_history_has_one_partition_per_finished_week_in_the_reporting_zone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, HISTORY, zone="America/New_York")
    job = build_definitions(config).resolve_job_def(HISTORY_JOB_NAME)
    assert job.partitions_def is not None and job.partitioned_config is not None
    with dg.instance_for_test() as instance:
        keys = job.partitions_def.get_partition_keys(
            current_time=datetime(2026, 10, 20, tzinfo=UTC),
            dynamic_partitions_store=instance,
        )
    # The week holding history_start is whole; the unfinished week is absent.
    assert keys == ["2026-10-05", "2026-10-12"]
    run_config = job.partitioned_config.get_run_config_for_partition_key("2026-10-05")
    assert run_config["ops"] == {
        HISTORY_OP_NAME: {
            "config": {
                "start": "2026-10-05T00:00:00-04:00",
                "end": "2026-10-12T00:00:00-04:00",
            }
        }
    }


def test_history_week_reloads_the_orders_created_in_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(monkeypatch, tmp_path, HISTORY, zone="America/New_York")
    shop = FakeShop()
    late = "2026-10-20T00:00:00Z"
    shop.add(order(1, created="2026-10-05T04:00:00Z", updated=late))
    shop.add(order(2, created="2026-10-05T03:59:59Z", updated=late))
    shop.add(order(3, created="2026-10-12T03:59:59Z", updated=late))
    SHOPS[str(tmp_path)] = shop
    history = build_history_job(config)
    assert history is not None
    job = dg.Definitions(
        jobs=[history],
        resources={"shopify_orders": FakeDltOrders(root=str(tmp_path))},
    ).resolve_job_def(HISTORY_JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance, partition_key="2026-10-05", raise_on_error=False
        )

    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.asset_key == SPEC.asset_key
    metadata = event.materialization.metadata
    assert (metadata["orders"].value, metadata["kind"].value) == (2, "reextract")
    assert metadata["workers"].value == 8
    [check] = result.get_asset_check_evaluations()
    assert (check.asset_key, check.check_name, check.passed) == (
        SPEC.asset_key,
        "open_rejects",
        True,
    )
