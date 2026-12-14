"""Evaluate the same Dagster schedules the daemon runs, without a chat process."""

from datetime import UTC, datetime, timedelta

import dagster as dg
import pytest
from analytics_client_config.reader import Reader
from analytics_client_config.run_tags import DEPENDENCY_DAY
from analytics_client_config.schedules import schedule
from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG

from analytics_ingestion.kit.dagster import ScheduleSpec, cadence_tags, refresh_schedule
from tests.dagster_runs import tick


def _timer(calendar: dict[str, object]) -> dg.ScheduleDefinition:
    settings = {"refresh": "daily", "calendar": calendar}
    refresh = schedule(Reader("test", "schedule", settings), "hourly")
    spec = ScheduleSpec("orders_load", cadence_tags("shopify_orders"), "Orders")
    return refresh_schedule(spec, refresh, "UTC")


def test_hold_and_exceptions_survive_reloading_and_keep_the_job_identity() -> None:
    calendar: dict[str, object] = {
        "rules": [{"start": "00:17", "everyMinutes": 240, "weekdays": [1, 2, 3, 4, 5]}],
        "zone": "America/New_York",
        "except": ["2026-12-25"],
        "pauseUntil": "2026-12-24T14:00:00Z",
    }
    timer = _timer(calendar)
    assert timer.name == "orders_refresh_schedule"
    assert timer.execution_timezone == "America/New_York"
    assert timer.cron_schedule == "17 0,4,8,12,16,20 * * 1,2,3,4,5"
    assert not tick(timer, datetime(2026, 12, 24, 13, 17, tzinfo=UTC)).requests
    assert tick(_timer(calendar), datetime(2026, 12, 24, 17, 17, tzinfo=UTC)).requests
    assert not tick(timer, datetime(2026, 12, 25, 17, 17, tzinfo=UTC)).requests


def test_nonexistent_minutes_are_skipped_and_folds_run_only_once() -> None:
    timer = _timer(
        {"zone": "America/New_York", "rules": [{"start": "01:30"}, {"start": "02:30"}]}
    )
    assert not tick(timer, datetime(2026, 3, 8, 7, 0, tzinfo=UTC)).requests
    assert not tick(timer, datetime(2026, 11, 1, 5, 30, tzinfo=UTC)).requests
    assert tick(timer, datetime(2026, 11, 1, 6, 30, tzinfo=UTC)).requests


def test_a_hold_or_exclusion_alone_keeps_the_same_clock_change_policy() -> None:
    settings = {
        "refresh": "daily",
        "at": "02:30",
        "calendar": {"zone": "America/New_York"},
    }
    refresh = schedule(Reader("test", "schedule", settings), "hourly")
    spec = ScheduleSpec("orders_load", cadence_tags("shopify_orders"), "Orders")
    timer = refresh_schedule(spec, refresh, "UTC")
    # Dagster advances the nonexistent 02:30 to 03:00. The preview skips it.
    assert not tick(timer, datetime(2026, 3, 8, 7, 0, tzinfo=UTC)).requests
    assert tick(timer, datetime(2026, 3, 9, 6, 30, tzinfo=UTC)).requests


def test_a_new_day_does_not_erase_the_minimum_interval_after_inputs() -> None:
    timer = _timer({"after": ["items_load"]})
    today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    previous = today - timedelta(minutes=10)
    with dg.instance_for_test() as instance:
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="orders_load",
                run_id="last",
                status=dg.DagsterRunStatus.SUCCESS,
                tags={
                    DEPENDENCY_DAY: f"{timer.name}:{previous.date()}",
                    SCHEDULED_EXECUTION_TIME_TAG: previous.isoformat(),
                },
            )
        )
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="items_load",
                run_id="parent",
                status=dg.DagsterRunStatus.SUCCESS,
            )
        )

        def starts(minute: int) -> bool:
            with dg.build_schedule_context(
                instance=instance,
                scheduled_execution_time=today + timedelta(minutes=minute),
            ) as context:
                return bool(timer.evaluate_tick(context).run_requests)

        assert not starts(49)
        assert starts(50)


def test_once_after_all_inputs_succeed_even_when_one_is_retried() -> None:
    timer = _timer({"after": ["items_load", "returns_load"]})
    with dg.instance_for_test() as instance:

        def ran(
            job: str,
            status: dg.DagsterRunStatus,
            run_id: str,
            tags: dict[str, str] | None = None,
        ) -> None:
            _ = instance.add_run(
                dg.DagsterRun(job_name=job, run_id=run_id, status=status, tags=tags)
            )

        def evaluate() -> list[dg.RunRequest]:
            with dg.build_schedule_context(
                instance=instance, scheduled_execution_time=datetime.now(UTC)
            ) as context:
                return list(timer.evaluate_tick(context).run_requests or [])

        ran("items_load", dg.DagsterRunStatus.SUCCESS, "items")
        ran("returns_load", dg.DagsterRunStatus.FAILURE, "failed")
        assert not evaluate()
        ran("returns_load", dg.DagsterRunStatus.SUCCESS, "succeeded")
        [request] = evaluate()
        ran(
            "orders_load",
            dg.DagsterRunStatus.SUCCESS,
            "downstream",
            dict(request.tags or {}),
        )
        ran("items_load", dg.DagsterRunStatus.SUCCESS, "repeated")
        assert not evaluate()


def test_removing_the_last_window_never_runs_the_preset() -> None:
    calendar: dict[str, object] = {"rules": []}
    timer = _timer(calendar)
    assert not tick(timer, datetime(2026, 12, 25, 6, 0, tzinfo=UTC)).requests
    assert not tick(_timer(calendar), datetime(2026, 12, 26, 6, 0, tzinfo=UTC)).requests


def test_multiple_windows_do_not_invent_starts_or_duplicate_coincident_ones() -> None:
    timer = _timer(
        {
            "rules": [
                {"start": "08:15"},
                {"start": "09:45"},
                {"start": "08:15"},
                {"start": "12:00", "enabled": False},
            ]
        }
    )
    assert timer.cron_schedule == ["15 8 * * *", "45 9 * * *"]
    assert len(tick(timer, datetime(2026, 12, 25, 8, 15, tzinfo=UTC)).requests) == 1
    assert not tick(timer, datetime(2026, 12, 25, 8, 45, tzinfo=UTC)).requests
    assert not tick(timer, datetime(2026, 12, 25, 12, 0, tzinfo=UTC)).requests


def test_dependencies_cannot_cycle() -> None:
    from analytics_ingestion.kit.calendar_ticks import check_dependencies

    one = _timer({"after": ["items_load"]})
    second = refresh_schedule(
        ScheduleSpec("items_load", cadence_tags("shopify_orders"), "Items"),
        schedule(
            Reader(
                "test",
                "schedule",
                {"refresh": "daily", "calendar": {"after": ["orders_load"]}},
            ),
            "hourly",
        ),
        "UTC",
    )
    with pytest.raises(ValueError, match="cycle"):
        check_dependencies(dg.Definitions(schedules=[one, second]))
