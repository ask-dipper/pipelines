"""The build after loads waits for a history load to end, then builds once."""

import time
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import dagster as dg
import pytest
from analytics_client_config.run_tags import LOADS_RAW

# Backfills, events and the remote origin types are internal; the sensor
# reads backfills and origins, and a run succeeds by an event.
from dagster._core.events import DagsterEvent, DagsterEventType
from dagster._core.execution.backfill import BulkActionStatus, PartitionBackfill
from dagster._core.remote_origin import (
    GrpcServerCodeLocationOrigin,
    RemoteJobOrigin,
    RemoteRepositoryOrigin,
)

from analytics_transformations.defs import dbt_build as module

START = datetime(2026, 11, 20, 12, tzinfo=UTC)
LOCATION = GrpcServerCodeLocationOrigin(
    host="ingestion", port=4000, location_name="ingestion"
)


def _at(minutes: int) -> datetime:
    return START + timedelta(minutes=minutes)


def _run(job: str, minutes: int, backfill: str | None = None) -> module.FinishedRun:
    return module.FinishedRun(
        run_id=f"{job}-{minutes}",
        job=job,
        location="ingestion",
        updated=_at(minutes),
        tags=LOADS_RAW,
        backfill=backfill,
    )


def _look(minutes: int) -> module.FinishedRun:
    """A run that loads nothing."""
    return module.FinishedRun(
        f"raw_look-{minutes}", "raw_look", "ingestion", _at(minutes), {}
    )


def _ended(backfill_id: str, minutes: int, *jobs: str) -> module.EndedBackfill:
    return module.EndedBackfill(backfill_id, _at(minutes), jobs)


def _history(
    running: frozenset[str], *ended: module.EndedBackfill, read: int = 60
) -> module.Backfills:
    """The history loads as Dagster reported them ``read`` minutes in."""
    return module.Backfills(running, ended, _at(read))


def _decide(
    runs: list[module.FinishedRun],
    backfills: module.Backfills,
    build_waiting: bool = False,
) -> module.Decision:
    return module.decide(runs, START.isoformat(), build_waiting, backfills)


def test_a_running_history_load_asks_for_no_build() -> None:
    backfills = _history(frozenset({"hist"}))
    decision = _decide([_run("orders_load", 2, "hist")], backfills)

    assert isinstance(decision.request, dg.SkipReason)
    # The run is looked at once: the build when the history load ends reads it.
    assert decision.cursor == _at(2).isoformat()


def test_a_history_load_that_ended_asks_for_one_build() -> None:
    backfills = _history(frozenset(), _ended("hist", 4, "orders_load"))
    decision = _decide([], backfills)

    assert isinstance(decision.request, dg.RunRequest)
    ended = int(_at(4).timestamp())
    assert decision.request.run_key == f"dbt_build:backfill:hist:{ended}"
    assert decision.request.tags == {"analytics/after-loads": "orders_load"}
    assert decision.cursor == _at(4).isoformat()


def test_a_regular_load_builds_while_a_history_load_runs() -> None:
    backfills = _history(frozenset({"hist"}))
    runs = [_run("orders_load", 2, "hist"), _run("klaviyo_load", 3)]
    decision = _decide(runs, backfills)

    assert isinstance(decision.request, dg.RunRequest)
    assert decision.request.run_key == "dbt_build:klaviyo_load-3"
    assert decision.request.tags == {"analytics/after-loads": "klaviyo_load"}


def test_a_history_load_with_no_successful_load_asks_for_none() -> None:
    backfills = _history(frozenset(), _ended("hist", 4))
    decision = _decide([], backfills)

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == _at(4).isoformat()


def test_a_waiting_build_covers_a_history_load_that_ended() -> None:
    backfills = _history(frozenset(), _ended("hist", 4, "orders_load"))
    decision = _decide([], backfills, build_waiting=True)

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == _at(4).isoformat()


def test_the_cursor_moves_to_the_latest_run_or_end() -> None:
    later_run = _decide(
        [_run("klaviyo_load", 6)],
        _history(frozenset(), _ended("hist", 4, "orders_load")),
    )
    later_end = _decide(
        [_run("klaviyo_load", 3)],
        _history(frozenset(), _ended("hist", 7, "orders_load")),
    )

    assert later_run.cursor == _at(6).isoformat()
    assert later_end.cursor == _at(7).isoformat()


def test_a_history_load_that_ended_before_the_cursor_asks_for_none() -> None:
    backfills = _history(frozenset(), _ended("hist", -1, "orders_load"))
    decision = _decide([], backfills)

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == START.isoformat()


def test_a_history_load_and_its_last_run_in_one_tick_build_once() -> None:
    backfills = _history(frozenset(), _ended("hist", 4, "orders_load"))
    runs = [_run("orders_load", 3, "hist"), _run("klaviyo_load", 2)]
    decision = _decide(runs, backfills)

    assert isinstance(decision.request, dg.RunRequest)
    assert decision.request.run_key == "dbt_build:orders_load-3"
    assert decision.request.tags == {
        "analytics/after-loads": "klaviyo_load, orders_load"
    }


def test_the_cursor_stays_at_or_before_the_history_load_read() -> None:
    """A history load that ends after it was read, and before a later run
    was, is seen ended on the next tick."""
    running = _history(frozenset({"hist"}), read=3)
    held = _decide([_run("orders_load", 2, "hist"), _look(5)], running)

    assert isinstance(held.request, dg.SkipReason)
    assert held.cursor == _at(3).isoformat()

    ended = _history(frozenset(), _ended("hist", 4, "orders_load"), read=6)
    later = module.decide([_look(5)], held.cursor, False, ended)

    assert isinstance(later.request, dg.RunRequest)
    assert later.request.tags == {"analytics/after-loads": "orders_load"}
    assert later.cursor == _at(5).isoformat()


@pytest.mark.parametrize("backfill", ["ended", "unknown"])
def test_a_run_of_a_history_load_no_longer_running_counts(backfill: str) -> None:
    """Dagster may retry a run after its history load has ended."""
    decision = _decide([_run("orders_load", 2, backfill)], _history(frozenset()))

    assert isinstance(decision.request, dg.RunRequest)
    assert decision.request.run_key == "dbt_build:orders_load-2"


def _add_load(
    instance: dg.DagsterInstance,
    run_id: str,
    backfill: str | None,
    job: str = "orders_load",
) -> None:
    origin = RemoteJobOrigin(RemoteRepositoryOrigin(LOCATION, "__repository__"), job)
    tags = {} if job == "__ASSET_JOB" else dict(LOADS_RAW)
    if backfill is not None:
        tags["dagster/backfill"] = backfill
    _ = instance.add_run(
        dg.DagsterRun(
            job_name=job,
            run_id=run_id,
            remote_job_origin=origin,
            status=dg.DagsterRunStatus.SUCCESS,
            tags=tags,
        )
    )


def _finish_look(instance: dg.DagsterInstance) -> None:
    """A run that loads nothing succeeds now. Unlike ``add_run``, which the
    database stamps to the second, success stamps the update exactly."""
    origin = RemoteJobOrigin(
        RemoteRepositoryOrigin(LOCATION, "__repository__"), "raw_look"
    )
    run = dg.DagsterRun(
        job_name="raw_look",
        run_id="look",
        remote_job_origin=origin,
        status=dg.DagsterRunStatus.STARTED,
    )
    _ = instance.add_run(run)
    success = DagsterEvent(DagsterEventType.RUN_SUCCESS.value, "raw_look")
    instance.report_dagster_event(success, "look")


def _backfill(
    created: float, ended: float | None = None, done: bool | None = None
) -> PartitionBackfill:
    """History load ``hist``, running until it ends, or ``done`` says so."""
    finished = ended is not None if done is None else done
    return PartitionBackfill(
        backfill_id="hist",
        status=(
            BulkActionStatus.COMPLETED_SUCCESS
            if finished
            else BulkActionStatus.REQUESTED
        ),
        from_failure=False,
        tags={},
        backfill_timestamp=created,
        backfill_end_timestamp=ended,
    )


def _tick(instance: dg.DagsterInstance, cursor: str) -> tuple[list[dg.RunRequest], str]:
    """The builds one tick asks for, and the cursor it leaves."""
    context = dg.build_sensor_context(instance=instance, cursor=cursor)
    sensor = module.build_definitions(True).resolve_sensor_def(module.SENSOR_NAME)
    result = sensor.evaluate_tick(context)
    assert result.cursor is not None
    return list(result.run_requests or []), result.cursor


def _cursor() -> str:
    return (datetime.now(UTC) - timedelta(minutes=1)).isoformat()


def test_a_tick_builds_a_regular_load() -> None:
    with dg.instance_for_test() as instance:
        _add_load(instance, "plain", None)
        requests, _ = _tick(instance, _cursor())

    [request] = requests
    assert request.run_key == "dbt_build:plain"


@pytest.mark.parametrize("job", ["orders_load", "__ASSET_JOB"])
def test_a_tick_holds_a_history_load_until_it_ends(job: str) -> None:
    with dg.instance_for_test() as instance:
        created = time.time()
        instance.add_backfill(_backfill(created))
        _add_load(instance, "history-run", "hist", job)
        held, cursor = _tick(instance, _cursor())
        assert held == []
        record = instance.get_run_record_by_id("history-run")
        assert record is not None
        assert datetime.fromisoformat(cursor) >= record.update_timestamp

        ended = time.time()
        instance.update_backfill(_backfill(created, ended))
        requests, _ = _tick(instance, cursor)

    [request] = requests
    assert request.run_key == f"dbt_build:backfill:hist:{int(ended)}"
    assert request.tags["analytics/after-loads"] == job


@pytest.mark.parametrize(("days", "builds"), [(29, True), (31, False)])
def test_a_tick_looks_back_a_bounded_time_for_history_loads(
    days: int, builds: bool
) -> None:
    """A history load created more than ENDED_LOOKBACK ago asks for no build
    when it ends. Its run is from before the cursor, so only its end counts."""
    with dg.instance_for_test() as instance:
        created = time.time() - timedelta(days=days).total_seconds()
        instance.add_backfill(_backfill(created))
        _add_load(instance, "history-run", "hist")
        cursor = datetime.now(UTC).isoformat()
        time.sleep(0.01)
        instance.update_backfill(_backfill(created, time.time()))
        requests, _ = _tick(instance, cursor)

    assert [str(request.run_key).split(":")[1] for request in requests] == (
        ["backfill"] if builds else []
    )


def test_a_tick_skips_a_history_load_that_ended_with_no_end_time() -> None:
    with dg.instance_for_test() as instance:
        created = time.time()
        instance.add_backfill(_backfill(created))
        _add_load(instance, "history-run", "hist")
        cursor = datetime.now(UTC).isoformat()
        time.sleep(0.01)
        instance.update_backfill(_backfill(created, done=True))
        requests, _ = _tick(instance, cursor)

    assert requests == []


def test_a_history_load_that_ends_between_the_reads_builds_next_tick(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The history load ends after the tick reads history loads and before it
    reads runs, which then include a later run that loads nothing."""
    with dg.instance_for_test() as instance:
        created = time.time()
        instance.add_backfill(_backfill(created))
        _add_load(instance, "history-run", "hist")
        read_runs = instance.get_run_records
        ends: list[float] = []

        def end_first(
            filters: dg.RunsFilter | None = None, limit: int | None = None
        ) -> Sequence[dg.RunRecord]:
            if not ends:
                time.sleep(0.01)
                ends.append(time.time())
                instance.update_backfill(_backfill(created, ends[0]))
                _finish_look(instance)
            return read_runs(filters=filters, limit=limit)

        monkeypatch.setattr(instance, "get_run_records", end_first)
        held, cursor = _tick(instance, _cursor())
        requests, _ = _tick(instance, cursor)

    assert held == []
    [request] = requests
    assert request.run_key == f"dbt_build:backfill:hist:{int(ends[0])}"
