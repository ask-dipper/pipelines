"""Evaluate the same Dagster schedules the daemon runs, without a chat process."""

from datetime import UTC, datetime, timedelta
from itertools import takewhile

import dagster as dg
import pytest
from analytics_client_config.reader import Reader
from analytics_client_config.run_tags import (
    DAILY_AUDIT_ROLE,
    DEPENDENCY_DAY,
    SCHEDULE_ROLE,
)
from analytics_client_config.schedules import schedule
from dagster._core.storage.tags import (
    RUN_KEY_TAG,
    SCHEDULE_NAME_TAG,
    SCHEDULED_EXECUTION_TIME_TAG,
)
from dagster._utils.schedules import schedule_execution_time_iterator

from analytics_ingestion.kit.calendar_ticks import check_dependencies
from analytics_ingestion.kit.dagster import (
    ScheduleSpec,
    cadence_tags,
    load_job,
    refresh_schedule,
)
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


def test_dry_run_bypasses_pause_without_consuming_the_automatic_start() -> None:
    timer = _timer({"after": ["items_load"], "pauseUntil": "2099-01-01T00:00:00Z"})
    at = datetime(2026, 12, 25, 10, tzinfo=UTC)
    with dg.instance_for_test() as instance:

        def requests(log_key: list[str] | None) -> list[dg.RunRequest]:
            # Only the daemon supplies a tick ID as the log key.
            with dg.ScheduleEvaluationContext(
                instance.get_ref(), at, log_key, "repo", timer.name
            ) as context:
                return list(timer.evaluate_tick(context).run_requests or [])

        assert not requests(["repo", timer.name, "111"])
        [manual] = requests(None)
        assert DEPENDENCY_DAY not in (manual.tags or {})
        assert not requests(["repo", timer.name, "112"])


def test_late_evening_fold_is_reachable_in_the_dagster_iterator() -> None:
    timer = _timer({"zone": "America/Santiago", "rules": [{"start": "23:30"}]})
    start = datetime(2026, 4, 4, 20, tzinfo=UTC)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    end = datetime(2026, 4, 5, 12, tzinfo=UTC)
    starts = [
        at.astimezone(UTC)
        for at in takewhile(lambda when: when < end, ticks)
        if tick(timer, at).requests
    ]
    assert starts == [datetime(2026, 4, 5, 3, 30, tzinfo=UTC)]


def test_midnight_gap_never_delays_or_hides_the_next_valid_starts() -> None:
    payload = {
        "refresh": "hourly",
        "calendar": {
            "zone": "America/Santiago",
            "rules": [{"start": "00:55"}, {"start": "01:00"}, {"start": "01:20"}],
        },
    }
    refresh = schedule(Reader("test", "schedule", payload), "sub_hourly")
    spec = ScheduleSpec("orders_load", cadence_tags("shopify_orders"), "Orders")
    timer = refresh_schedule(spec, refresh, "UTC")
    start = datetime(2026, 9, 6, 3, 50, tzinfo=UTC)
    end = datetime(2026, 9, 6, 5, 0, tzinfo=UTC)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    due = list(takewhile(lambda at: at.timestamp() < end.timestamp(), ticks))
    instants = [at.astimezone(UTC) for at in due]
    assert instants == sorted(instants)
    assert [at.astimezone(UTC) for at in due if tick(timer, at).requests] == [
        datetime(2026, 9, 6, 4, minute, tzinfo=UTC) for minute in (0, 20)
    ]


def test_valid_start_just_after_a_quarter_hour_clock_change() -> None:
    timer = _timer(
        {"zone": "Pacific/Chatham", "rules": [{"start": "02:55"}, {"start": "03:55"}]}
    )
    start = datetime(2026, 9, 26, 13, tzinfo=UTC)
    end = start + timedelta(hours=2)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    assert [
        at.astimezone(UTC)
        for at in takewhile(lambda t: t.timestamp() < end.timestamp(), ticks)
        if tick(timer, at).requests
    ] == [datetime(2026, 9, 26, 14, 10, tzinfo=UTC)]


def test_latest_tick_after_restart_is_the_real_midday_start() -> None:
    timer = _timer(
        {"zone": "America/New_York", "rules": [{"start": "00:10"}, {"start": "12:20"}]}
    )
    start = datetime(2026, 12, 25, 17, 15, tzinfo=UTC)
    end = start + timedelta(hours=1)
    ticks = schedule_execution_time_iterator(
        start.timestamp(), timer.cron_schedule, timer.execution_timezone
    )
    # Without a partition set the daemon keeps only the latest due tick.
    due = list(takewhile(lambda t: t.timestamp() <= end.timestamp(), ticks))
    assert due[-1].astimezone(UTC) == datetime(2026, 12, 25, 17, 20, tzinfo=UTC)
    assert tick(timer, due[-1]).requests


def test_dependency_spacing_measures_elapsed_time_across_the_spring_gap() -> None:
    payload = {
        "refresh": "daily",
        "calendar": {"zone": "America/New_York", "after": ["items_load"]},
    }
    refresh = schedule(Reader("test", "schedule", payload), "daily")
    timer = refresh_schedule(
        ScheduleSpec("orders_load", cadence_tags("shopify_orders"), "Orders"),
        refresh,
        "UTC",
    )
    with dg.instance_for_test() as instance:
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="orders_load",
                run_id="previous",
                status=dg.DagsterRunStatus.SUCCESS,
                tags={
                    DEPENDENCY_DAY: f"{timer.name}:2026-03-07",
                    SCHEDULED_EXECUTION_TIME_TAG: "2026-03-08T04:30:00+00:00",
                },
            )
        )
        with dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 3, 9, 3, 30, tzinfo=UTC),
        ) as context:
            result = timer.evaluate_tick(context)
            assert "minimum interval" in (result.skip_message or "")


@pytest.mark.parametrize("repair_only", [False, True])
@pytest.mark.parametrize("delay", [0, 5])
def test_interrupted_dependency_tick_recovers_once(
    repair_only: bool, delay: int
) -> None:
    timer = _timer({"after": ["items_load"]})
    at = datetime.now(UTC).replace(hour=10, minute=0, second=0, microsecond=0)
    with dg.instance_for_test() as instance:

        def requests(when: datetime) -> list[dg.RunRequest]:
            with dg.build_schedule_context(
                instance=instance, scheduled_execution_time=when
            ) as context:
                return list(timer.evaluate_tick(context).run_requests or [])

        _ = instance.add_run(
            dg.DagsterRun(
                job_name="items_load",
                run_id="input",
                status=dg.DagsterRunStatus.SUCCESS,
            )
        )
        [first] = requests(at)
        key = f"{first.run_key}:repair" if repair_only else str(first.run_key)
        original = {
            **(first.tags or {}),
            RUN_KEY_TAG: key,
            SCHEDULE_NAME_TAG: timer.name,
            SCHEDULED_EXECUTION_TIME_TAG: at.isoformat(),
        }
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="orders_load",
                run_id="interrupted",
                status=dg.DagsterRunStatus.SUCCESS
                if repair_only
                else dg.DagsterRunStatus.NOT_STARTED,
                tags=original,
            )
        )
        # A restarted daemon only evaluates the latest due minute.
        later = at + timedelta(minutes=delay)
        [regular] = requests(later)
        assert regular.run_key == first.run_key
        assert not str(regular.run_key).endswith(":repair")
        tags = {
            **(regular.tags or {}),
            SCHEDULE_NAME_TAG: timer.name,
            SCHEDULED_EXECUTION_TIME_TAG: later.isoformat(),
            RUN_KEY_TAG: str(regular.run_key),
        }
        existing = instance.get_runs(filters=dg.RunsFilter(tags=tags))
        if repair_only:
            assert not existing
            _ = instance.add_run(
                dg.DagsterRun(
                    job_name="orders_load",
                    run_id="current",
                    status=dg.DagsterRunStatus.SUCCESS,
                    tags=tags,
                )
            )
        else:
            # The daemon's lookup by schedule, timestamp and key reuses the orphan.
            assert [run.run_id for run in existing] == ["interrupted"]
            _ = instance.report_run_failed(existing[0])
        assert not requests(later + timedelta(minutes=1))


def test_midnight_retires_only_unsubmitted_dependency_requests() -> None:
    timer = _timer({"after": ["items_load"]})
    today = datetime.now(UTC).replace(hour=2, minute=0, second=0, microsecond=0)
    before = today.replace(hour=0) - timedelta(minutes=1)
    with dg.instance_for_test() as instance:
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="items_load",
                run_id="parent",
                status=dg.DagsterRunStatus.SUCCESS,
            )
        )
        for key, status in (
            ("orphan", dg.DagsterRunStatus.NOT_STARTED),
            ("running", dg.DagsterRunStatus.STARTED),
        ):
            _ = instance.add_run(
                dg.DagsterRun(
                    job_name="orders_load",
                    run_id=key,
                    status=status,
                    tags={
                        RUN_KEY_TAG: f"{timer.name}:{before.date()}",
                        DEPENDENCY_DAY: f"{timer.name}:{before.date()}",
                        SCHEDULED_EXECUTION_TIME_TAG: before.isoformat(),
                        SCHEDULE_NAME_TAG: timer.name,
                    },
                )
            )
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=today
        ) as context:
            assert not timer.evaluate_tick(context).run_requests
            stale = instance.get_run_by_id("orphan")
            assert stale and stale.status == dg.DagsterRunStatus.CANCELED
            running = instance.get_run_by_id("running")
            assert running and running.status == dg.DagsterRunStatus.STARTED
            _ = instance.report_run_failed(running)
            [request] = timer.evaluate_tick(context).run_requests or []
            assert request.tags[DEPENDENCY_DAY] == f"{timer.name}:{today.date()}"


def test_source_name_containing_audit_schedule_counts_as_a_regular_input() -> None:
    timer = _timer({"after": ["pipe_audit_schedule_load"]})
    with dg.instance_for_test() as instance:
        _ = instance.add_run(
            dg.DagsterRun(
                job_name="pipe_audit_schedule_load",
                run_id="parent",
                status=dg.DagsterRunStatus.SUCCESS,
                tags={SCHEDULE_NAME_TAG: "pipe_audit_schedule_refresh_schedule"},
            )
        )
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=datetime.now(UTC)
        ) as context:
            assert timer.evaluate_tick(context).run_requests


def test_audits_can_follow_their_own_regular_load_but_need_a_real_input() -> None:
    timer = _timer({"after": ["orders_load"]})
    audit = dg.ScheduleDefinition(
        job_name=timer.job_name,
        name="orders_daily_audit_schedule",
        cron_schedule=timer.cron_schedule,
        tags={**timer.tags, SCHEDULE_ROLE: DAILY_AUDIT_ROLE},
    )

    @dg.asset(description="Fixture orders.")
    def orders() -> None:
        return None

    job = load_job("orders_load", [orders], {})
    check_dependencies(dg.Definitions(assets=[orders], schedules=[audit], jobs=[job]))
    with pytest.raises(ValueError, match="Unknown upstream"):
        check_dependencies(dg.Definitions(schedules=[audit]))


def test_dependencies_cannot_cycle() -> None:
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
