"""Report schedules pass instants; history passes unconverted shop-date labels."""

from datetime import UTC, date, datetime, timedelta, tzinfo
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import parse
from dagster._core.remote_origin import (
    GrpcServerCodeLocationOrigin,
    RemoteJobOrigin,
    RemoteRepositoryOrigin,
)

from analytics_ingestion.definitions import defs as ingestion_definitions
from analytics_ingestion.defs import shopify_landing_pages, shopify_sessions
from analytics_ingestion.shopify import report_dagster
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.report_dagster import ShopifyReportResource
from analytics_ingestion.shopify.report_source import ReportRun
from analytics_ingestion.shopify.reports import ReportKind
from tests.dagster_runs import tick, tick_config

BASE = """version: 1
client: example
reporting_time_zone: America/Los_Angeles
warehouse: ducklake
"""
TICK = datetime(2026, 10, 14, 16, 20, tzinfo=UTC)
SEED = "2026-10-01T00:00:00+00:00"
CALLS: list[tuple[ReportKind, ReportRun]] = []


class FakeReport(ShopifyReportResource):
    def load(self, kind: ReportKind, run: ReportRun) -> dict[str, str | int]:
        CALLS.append((kind, run))
        return {"rows": 7, "report": kind}


def definitions(kind: ReportKind, options: str = "") -> dg.Definitions:
    config = parse(BASE + f"sources:\n  shopify_{kind}:\n" + options)
    module = shopify_sessions if kind == "sessions" else shopify_landing_pages
    return module.build_definitions(config)


def fake_definitions(kind: ReportKind, options: str = "") -> dg.Definitions:
    defs = definitions(kind, options)
    return dg.Definitions(
        assets=defs.assets,
        jobs=defs.jobs,
        schedules=defs.schedules,
        resources={"shopify_reports": FakeReport()},
    )


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_report_registration_is_opt_in_and_manual_by_default(kind: ReportKind) -> None:
    module = shopify_sessions if kind == "sessions" else shopify_landing_pages
    disabled = module.build_definitions(parse(BASE))
    assert not disabled.assets and not disabled.jobs and not disabled.schedules
    defs = definitions(kind)
    dg.Definitions.validate_loadable(defs)
    assert not defs.schedules
    assert {job.name for job in defs.jobs or []} == {f"shopify_{kind}_dlt_load"}
    assert set(defs.resolve_asset_graph().get_all_asset_keys()) == {
        dg.AssetKey(["raw", "shopify", f"shopify_{kind}_raw"])
    }


def test_both_reports_can_load_together_without_shared_exclusive_tags() -> None:
    merged = dg.Definitions.merge(definitions("sessions"), definitions("landing_pages"))
    dg.Definitions.validate_loadable(merged)
    tags = {
        merged.resolve_job_def(f"shopify_{kind}_dlt_load").tags[
            "analytics/exclusive-resource"
        ]
        for kind in ("sessions", "landing_pages")
    }
    assert tags == {"shopify-sessions", "shopify-landing-pages"}


def test_code_location_discovers_both_report_modules(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "client.yaml"
    _ = path.write_text(
        BASE + "sources:\n  shopify_sessions:\n  shopify_landing_pages:\n"
    )
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(path))
    loaded = ingestion_definitions()
    dg.Definitions.validate_loadable(loaded)
    assert {"shopify_sessions_dlt_load", "shopify_landing_pages_dlt_load"} <= {
        job.name for job in loaded.jobs or []
    }


@pytest.mark.parametrize(
    ("kind", "cadence", "cron"),
    [
        ("sessions", "hourly", "56 * * * *"),
        ("sessions", "daily", "56 6 * * *"),
        ("landing_pages", "daily", "0 6 * * *"),
        ("landing_pages", "weekly", "0 6 * * 0"),
    ],
)
def test_schedule_cadence_and_seed(kind: ReportKind, cadence: str, cron: str) -> None:
    options = f"    schedule:\n      start: '{SEED}'\n      refresh: {cadence}\n"
    defs = definitions(kind, options)
    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.cron_schedule == cron
    [request] = tick(schedule, TICK).requests
    assert request.run_config == {
        "ops": {
            f"raw__shopify__shopify_{kind}_raw": {
                "config": {"kind": "refresh", "start": SEED, "end": TICK.isoformat()}
            }
        }
    }
    assert request.tags["dagster/priority"] == "10"
    assert request.run_key is not None


def test_a_tick_asked_about_ahead_of_its_time_ends_now() -> None:
    # Dagster's dry run evaluates a schedule's next tick, which Dipper then
    # starts at once. A window that ended at that tick would move the cursor
    # past rows that don't exist yet.
    options = f"    schedule: {{start: '{SEED}', refresh: daily}}\n"
    defs = definitions("sessions", options)
    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    before = datetime.now(UTC).replace(microsecond=0)
    config = tick_config(
        schedule, before + timedelta(hours=15), "raw__shopify__shopify_sessions_raw"
    )
    end = datetime.fromisoformat(str(config["end"]))
    assert before <= end <= datetime.now(UTC)


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
@pytest.mark.parametrize(
    "status", [dg.DagsterRunStatus.QUEUED, dg.DagsterRunStatus.STARTED]
)
def test_refresh_skips_an_active_load(
    kind: ReportKind, status: dg.DagsterRunStatus
) -> None:
    defs = definitions(kind, f"    schedule: {{start: '{SEED}', refresh: daily}}\n")
    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    origin = RemoteJobOrigin(
        RemoteRepositoryOrigin(
            GrpcServerCodeLocationOrigin(host="ingestion", port=4000), "__repository__"
        ),
        f"shopify_{kind}_dlt_load",
    )
    with (
        dg.instance_for_test() as instance,
        dg.build_schedule_context(
            instance=instance, scheduled_execution_time=TICK
        ) as context,
    ):
        _ = instance.create_run_for_job(
            defs.resolve_job_def(f"shopify_{kind}_dlt_load"),
            status=status,
            remote_job_origin=origin,
        )
        result = schedule.evaluate_tick(context)
    assert not result.run_requests
    assert result.skip_message and "queued or running" in result.skip_message


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_manual_day_load_uses_injected_resource_and_publishes_metadata(
    kind: ReportKind,
) -> None:
    CALLS.clear()
    job = fake_definitions(kind).resolve_job_def(f"shopify_{kind}_dlt_load")
    assert job.tags["dagster/max_runtime"] == "1200"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={
                "ops": {
                    f"raw__shopify__shopify_{kind}_raw": {
                        "config": {"day": "2026-10-13", "end": TICK.isoformat()}
                    }
                }
            },
        )
    assert result.success
    [event] = result.get_asset_materialization_events()
    assert event.materialization.metadata["rows"].value == 7
    [(actual_kind, run)] = CALLS
    assert actual_kind == kind and run.day == date(2026, 10, 13)
    assert run.start is None and run.end == TICK
    assert run.run_id == result.run_id


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_history_partitions_keep_shop_date_and_lower_priority(
    kind: ReportKind, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Clock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return TICK.astimezone(tz)

    monkeypatch.setattr(report_dagster, "datetime", Clock)
    CALLS.clear()
    defs = fake_definitions(kind, "    history_start: '2026-10-13'\n")
    job = defs.resolve_job_def(f"shopify_{kind}_history")
    assert job.tags["analytics/exclusive-resource"] == (
        "shopify-sessions" if kind == "sessions" else "shopify-landing-pages"
    )
    assert job.tags["dagster/priority"] == "-5"
    assert job.tags["dagster/max_runtime"] == "1200"
    partitions = job.partitions_def
    assert isinstance(partitions, dg.DailyPartitionsDefinition)
    assert partitions.timezone == "America/Los_Angeles"
    assert partitions.get_partition_keys(current_time=TICK) == [
        "2026-10-13",
        "2026-10-14",
    ]
    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance, partition_key="2026-10-13")
    assert result.success
    [(actual_kind, run)] = CALLS
    assert actual_kind == kind and run.day == date(2026, 10, 13)
    assert run.start is None and run.end == TICK
    [event] = result.get_asset_materialization_events()
    assert event.materialization.asset_key == dg.AssetKey(
        ["raw", "shopify", f"shopify_{kind}_raw"]
    )


def test_a_history_run_launched_with_only_its_partition_tag_loads_that_day() -> None:
    CALLS.clear()
    defs = fake_definitions("sessions", "    history_start: '2026-10-13'\n")
    job = defs.resolve_job_def("shopify_sessions_history")
    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance, tags={"dagster/partition": "2026-10-13"}
        )
    assert result.success
    [(_, run)] = CALLS
    assert run.day == date(2026, 10, 13) and run.start is None


@pytest.mark.parametrize("kind", ["sessions", "landing_pages"])
def test_runtime_resource_refuses_a_source_removed_from_config(
    kind: ReportKind, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(report_dagster, "client_config", lambda: parse(BASE))
    with pytest.raises(
        ConfigurationError, match=f"sources.shopify_{kind} is not listed"
    ):
        _ = ShopifyReportResource().load(
            kind, ReportRun("removed-source", TICK, day=date(2026, 10, 13))
        )


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"start": SEED, "day": "2026-10-13"},
        {"day": "20261013"},
        {"day": "2026-02-30"},
        {"day": "2026-10-13", "end": "2026-10-14T16:20:00"},
        {"day": "2026-10-13", "kind": "sweep"},
    ],
)
def test_invalid_manual_request_fails_before_loading(config: dict[str, str]) -> None:
    CALLS.clear()
    job = fake_definitions("sessions").resolve_job_def("shopify_sessions_dlt_load")
    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={
                "ops": {"raw__shopify__shopify_sessions_raw": {"config": config}}
            },
            raise_on_error=False,
        )
    assert not result.success
    assert not CALLS
    assert not any(
        event.event_type_value == "STEP_UP_FOR_RETRY" for event in result.all_events
    )
