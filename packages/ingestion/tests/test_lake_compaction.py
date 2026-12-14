"""Per-source DuckLake compaction: flushing, rewriting deletes, merging files,
and serializing each source with its exclusive-resource tag."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import parse
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, WORK_LANE
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.defs import lake_compaction
from analytics_ingestion.defs.lake_compaction import (
    JOB_NAME,
    SCHEDULE_NAME,
    build_definitions,
)
from analytics_ingestion.kit.dagster import BACKGROUND_PRIORITY, NIGHTLY_HOUR
from analytics_ingestion.kit.lake_compaction import (
    FLUSH_BACKOFF,
    FLUSH_INITIAL_WAIT_SECONDS,
    Compacted,
    compact,
    flush_inlined_table,
)
from analytics_ingestion.kit.runtime import resource_tag
from tests.test_kit import DUCKLAKE
from tests.test_kit_coverage import ducklake

LAKE_WITH_SOURCES = """\
version: 1
client: fixture
reporting_time_zone: America/Denver
warehouse: ducklake
sources:
  shopify_orders:
    schedule: {refresh: hourly}
    history_start: "2026-11-01"
  veracore:
    elevate:
      schedule: {refresh: daily}
      history_start: "2026-11-01"
"""
PRODUCTION = {"ANALYTICS_ENVIRONMENT": "production"}
BATCH_A = [{"id": n, "name": f"a-{n}"} for n in range(100)]
BATCH_B = [{"id": n, "name": f"b-{n}"} for n in range(100, 200)]


def _fragmented(root: Path) -> Pipeline:
    pipeline = ducklake(root)
    _ = pipeline.run(BATCH_A, table_name="items", write_disposition="append")
    _ = pipeline.run(BATCH_B, table_name="items", write_disposition="append")
    with pipeline.sql_client() as client:
        _ = client.execute_sql(
            "insert into items (id, name, _dlt_load_id, _dlt_id) "
            "values (999, 'inlined', 'manual', 'manual-1')"
        )
        _ = client.execute_sql("delete from items where id < 20")
    return pipeline


def _table_files(pipeline: Pipeline, table: str) -> tuple[int, int]:
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select file_count, delete_file_count from ducklake_table_info('lake') "
            "where table_name = %s",
            table,
        )
    assert rows
    return int(str(rows[0][0])), int(str(rows[0][1]))


def _snapshots(pipeline: Pipeline) -> int:
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select count(*) from ducklake_snapshots('lake')"
        )
    assert rows
    return int(str(rows[0][0]))


def _item_count(pipeline: Pipeline) -> int:
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select count(*) from items"
        )
    assert rows
    return int(str(rows[0][0]))


def test_compact_flushes_rewrites_and_merges_without_losing_rows(
    tmp_path: Path,
) -> None:
    pipeline = _fragmented(tmp_path)
    before_files, _ = _table_files(pipeline, "items")
    assert before_files >= 2

    done = compact(pipeline.destination, ("raw",))

    assert done.flushed >= 1
    assert done.rewritten >= 1
    assert done.merged >= 1
    assert _table_files(pipeline, "items") == (1, 0)
    assert _item_count(pipeline) == 181


def test_compact_is_a_noop_on_an_already_compacted_schema(tmp_path: Path) -> None:
    pipeline = _fragmented(tmp_path)
    _ = compact(pipeline.destination, ("raw",))
    before = _snapshots(pipeline)

    again = compact(pipeline.destination, ("raw",))

    assert again == Compacted(flushed=0, rewritten=0, merged=0)
    assert _snapshots(pipeline) == before


def test_compact_skips_unloaded_schemas(tmp_path: Path) -> None:
    pipeline = ducklake(tmp_path)
    _ = pipeline.run(BATCH_A, table_name="items", write_disposition="append")

    done = compact(pipeline.destination, ("raw_never_loaded",))

    assert done == Compacted(flushed=0, rewritten=0, merged=0)


def test_compact_flushes_inlined_deletes_without_resurrecting_rows(
    tmp_path: Path,
) -> None:
    pipeline = ducklake(tmp_path)
    batch = [{"id": n, "name": f"n-{n}"} for n in range(1_000)]
    _ = pipeline.run(batch, table_name="items", write_disposition="append")
    with pipeline.sql_client() as client:
        # Two Parquet delete batches build a partial_max delete file; a third
        # small delete (<= 10 rows) records inlined deletes beside it.
        _ = client.execute_sql("delete from items where id % 5 = 0")
        _ = client.execute_sql("delete from items where id % 7 = 0")
        _ = client.execute_sql("delete from items where id in (11, 22, 33, 44)")

    done = compact(pipeline.destination, ("raw",))

    assert done.rewritten >= 1
    assert _table_files(pipeline, "items") == (1, 0)
    expected = sum(
        1
        for n in range(1_000)
        if n % 5 != 0 and n % 7 != 0 and n not in {11, 22, 33, 44}
    )
    with pipeline.sql_client() as client:
        rows = client.execute_sql("select count(*) from items where id % 2 >= 0")
    assert rows == [(expected,)]


def test_flush_table_disables_internal_retries_and_retries_conflicts() -> None:
    calls: list[tuple[str, tuple[object, ...]]] = []
    sleeps: list[float] = []
    flush_attempts = 0

    class FakeClient:
        def execute_sql(
            self, sql: str, *args: object
        ) -> Sequence[Sequence[object]] | None:
            nonlocal flush_attempts
            calls.append((sql, args))
            if sql.startswith("SELECT current_setting"):
                return [(100,)]
            if "ducklake_flush_inlined_data" in sql:
                flush_attempts += 1
                if flush_attempts < 3:
                    cause = RuntimeError(
                        "Failed to commit DuckLake transaction.\n"
                        "Exceeded the maximum retry count of 0 set by the "
                        "ducklake_max_retry_count setting."
                    )
                    raise RuntimeError("dlt wrapper") from cause
                return [("raw", "items", 1)]
            return None

    flushed = flush_inlined_table(FakeClient(), "raw", "items", sleep=sleeps.append)

    assert flushed == 1
    assert flush_attempts == 3
    assert sleeps == [
        FLUSH_INITIAL_WAIT_SECONDS,
        FLUSH_INITIAL_WAIT_SECONDS * FLUSH_BACKOFF,
    ]
    assert calls[0] == ("SELECT current_setting('ducklake_max_retry_count')", ())
    assert calls[1] == ("SET ducklake_max_retry_count = 0", ())
    assert calls[-1] == ("SET ducklake_max_retry_count = 100", ())
    flush_calls = [c for c in calls if "ducklake_flush_inlined_data" in c[0]]
    assert len(flush_calls) == 3
    assert all(args == ("raw", "items") for _, args in flush_calls)


def test_flush_table_restores_retry_count_on_non_conflict_error() -> None:
    calls: list[str] = []
    sleeps: list[float] = []

    class FailingClient:
        def execute_sql(
            self, sql: str, *_args: object
        ) -> Sequence[Sequence[object]] | None:
            calls.append(sql)
            if sql.startswith("SELECT current_setting"):
                return [(42,)]
            if "ducklake_flush_inlined_data" in sql:
                raise RuntimeError("permission denied")
            return None

    with pytest.raises(RuntimeError, match="permission denied"):
        _ = flush_inlined_table(FailingClient(), "raw", "items", sleep=sleeps.append)

    assert sleeps == []
    assert calls == [
        "SELECT current_setting('ducklake_max_retry_count')",
        "SET ducklake_max_retry_count = 0",
        "CALL ducklake_flush_inlined_data('lake', schema_name => %s, table_name => %s)",
        "SET ducklake_max_retry_count = 42",
    ]


@pytest.mark.parametrize(
    ("text", "environment"),
    [
        (LAKE_WITH_SOURCES.replace("ducklake", "snowflake"), "production"),
        (LAKE_WITH_SOURCES, "local"),
        (LAKE_WITH_SOURCES, "ci"),
    ],
)
def test_compaction_only_exists_for_ducklake_serving_environments(
    text: str, environment: str
) -> None:
    loaded = build_definitions(parse(text), {"ANALYTICS_ENVIRONMENT": environment})

    assert not loaded.jobs
    assert not loaded.schedules


def test_compaction_job_tags_and_schedule_timing() -> None:
    loaded = build_definitions(parse(LAKE_WITH_SOURCES), PRODUCTION)
    job = loaded.resolve_job_def(JOB_NAME)
    schedule = loaded.resolve_schedule_def(SCHEDULE_NAME)

    assert job.tags.items() >= WORK_LANE.items()
    assert "analytics/startable" not in job.tags
    assert job.tags.get("dagster/retry_on_asset_or_op_failure") == "false"
    assert schedule.job_name == JOB_NAME
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
    assert schedule.execution_timezone == "America/Denver"
    minute, hour, *days = str(schedule.cron_schedule).split()
    assert (hour, days) == (str(NIGHTLY_HOUR + 1), ["*", "*", "*"])
    assert 0 <= int(minute) < 60


def test_compaction_schedule_emits_one_request_per_idle_source() -> None:
    loaded = build_definitions(parse(LAKE_WITH_SOURCES), PRODUCTION)
    schedule = loaded.resolve_schedule_def(SCHEDULE_NAME)
    assert isinstance(schedule, dg.ScheduleDefinition)
    at = datetime.now(UTC) - timedelta(minutes=1)

    with dg.instance_for_test() as instance:
        _ = instance.create_run_for_job(
            loaded.resolve_job_def(JOB_NAME),
            run_config={
                "ops": {"compact_source": {"config": {"source": "shopify_orders"}}}
            },
            status=dg.DagsterRunStatus.STARTED,
            tags={EXCLUSIVE_RESOURCE: resource_tag("shopify_orders")},
        )
        with dg.build_schedule_context(instance, scheduled_execution_time=at) as tick:
            requests = schedule.evaluate_tick(tick).run_requests or []

    assert len(requests) == 1
    [request] = requests
    assert (
        request.tags.items()
        >= {
            EXCLUSIVE_RESOURCE: resource_tag("veracore.elevate"),
            **BACKGROUND_PRIORITY,
        }.items()
    )
    assert request.run_config == {
        "ops": {"compact_source": {"config": {"source": "veracore.elevate"}}}
    }


def test_compaction_job_holds_the_source_tag_and_reports_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = tmp_path / "client.yaml"
    _ = settings.write_text(LAKE_WITH_SOURCES)
    password = tmp_path / "catalog_password"
    _ = password.write_text("pw\n")
    for name, value in {
        **DUCKLAKE,
        **PRODUCTION,
        "ANALYTICS_CLIENT_CONFIG": str(settings),
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path / "state"),
        "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
        "DUCKLAKE_DATA_PATH": str(tmp_path / "lake"),
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("PGPASSWORD", raising=False)

    seen: list[tuple[str, ...]] = []

    def fake_compact(_: object, schemas: Sequence[str]) -> Compacted:
        seen.append(tuple(schemas))
        return Compacted(flushed=2, rewritten=3, merged=4)

    monkeypatch.setattr(lake_compaction, "compact", fake_compact)
    loaded = build_definitions(parse(LAKE_WITH_SOURCES), PRODUCTION)
    job = loaded.resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={
                "ops": {"compact_source": {"config": {"source": "shopify_orders"}}}
            },
        )

    assert result.success
    assert seen == [("raw_shopify_orders", "raw_shopify_orders_staging")]
    [materialized] = [
        event
        for event in result.all_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    reported = materialized.step_output_data.metadata
    assert {name: value.value for name, value in reported.items()} == {
        "source": "shopify_orders",
        "flushed": 2,
        "rewritten": 3,
        "merged": 4,
    }


def test_compaction_job_refuses_when_source_load_is_active(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = tmp_path / "client.yaml"
    _ = settings.write_text(LAKE_WITH_SOURCES)
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(settings))
    monkeypatch.setenv("ANALYTICS_ENVIRONMENT", "production")
    loaded = build_definitions(parse(LAKE_WITH_SOURCES), PRODUCTION)
    job = loaded.resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        _ = instance.create_run_for_job(
            job,
            run_config={
                "ops": {"compact_source": {"config": {"source": "shopify_orders"}}}
            },
            status=dg.DagsterRunStatus.STARTED,
            tags={EXCLUSIVE_RESOURCE: resource_tag("shopify_orders")},
        )
        result = job.execute_in_process(
            instance=instance,
            run_config={
                "ops": {"compact_source": {"config": {"source": "shopify_orders"}}}
            },
            raise_on_error=False,
        )

    assert not result.success


def test_compaction_job_refuses_unknown_source(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = tmp_path / "client.yaml"
    _ = settings.write_text(LAKE_WITH_SOURCES)
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(settings))
    monkeypatch.setenv("ANALYTICS_ENVIRONMENT", "production")
    loaded = build_definitions(parse(LAKE_WITH_SOURCES), PRODUCTION)
    job = loaded.resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={"ops": {"compact_source": {"config": {"source": "unknown"}}}},
            raise_on_error=False,
        )

    assert not result.success
