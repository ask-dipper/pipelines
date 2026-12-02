"""``raw_migrations_run`` and the sensor that starts it after an upgrade."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import dagster as dg
import dlt
import pytest
from analytics_client_config import MIGRATION_STATUS_VARIABLE, renames_for_source
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE

from analytics_ingestion.defs import raw_migrations as module
from analytics_ingestion.kit.migrations import MigrationConflictError
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.source_data import migrate_source, owned
from tests.dagster_runs import report
from tests.duckdb_reads import raw_rows
from tests.source_environment import write_environment
from tests.test_source_contract import load

ORDERS = "sources:\n  shopify_orders:\n    history_start: 2026-01-01\n"
TWO = ORDERS + "  klaviyo:\n    history_start: 2026-01-01\n"
KLAVIYO = "sources:\n  klaviyo:\n    history_start: 2026-01-01\n"
SUCCESS = dg.DagsterRunStatus.SUCCESS
FAILURE = dg.DagsterRunStatus.FAILURE
QUEUED = dg.DagsterRunStatus.QUEUED


def _environment(
    root: Path, monkeypatch: pytest.MonkeyPatch, body: str = ORDERS
) -> dict[str, str]:
    env = write_environment(monkeypatch, root, body)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return env


def _seed_legacy(env: Mapping[str, str]) -> Path:
    where = target(env, "shopify_orders")
    pipeline = where.source_pipeline("shopify_orders_raw")
    _ = open_writes(pipeline).run(
        dlt.resource([{"shop_id": "s", "order_id": "o"}], name="orders")
    )
    return where.duckdb_path


def _schemata(database: Path) -> set[str]:
    rows = raw_rows(
        database,
        "select schema_name from information_schema.schemata "
        "where catalog_name = current_database()",
    )
    return {str(name) for (name,) in rows}


def _execute(source: str, tags: Mapping[str, str]) -> dg.ExecuteInProcessResult:
    with dg.instance_for_test() as instance:
        return module.job.execute_in_process(
            run_config={"ops": {"run_raw_migrations": {"config": {"source": source}}}},
            instance=instance,
            tags=dict(tags),
            raise_on_error=False,
        )


def _resource(env: Mapping[str, str], source: str) -> dict[str, str]:
    what = owned(env, source)
    assert what is not None
    return {EXCLUSIVE_RESOURCE: what.resource}


def _failure(result: dg.ExecuteInProcessResult) -> str:
    assert not result.success
    failure = next(e for e in result.all_events if e.event_type_value == "STEP_FAILURE")
    return str(failure.step_failure_data.error)


def test_run_migrates_legacy_schema_and_reports_metadata(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch)
    database = _seed_legacy(env)

    result = _execute("shopify_orders", _resource(env, "shopify_orders"))

    assert result.success
    assert "shopify_orders_raw" not in _schemata(database)
    assert "raw_shopify_orders" in _schemata(database)
    assert report(result)["source"] == "shopify_orders"
    migrated = cast(list[dict[str, object]], report(result)["migrated"])
    assert len(migrated) == 1
    assert migrated[0]["new_schema"] == "raw_shopify_orders"


def test_run_refuses_unlisted_non_migrated_and_untagged_runs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch, TWO)
    database = _seed_legacy(env)

    assert "does not turn" in _failure(
        _execute("loop_returns", {EXCLUSIVE_RESOURCE: "loop-returns"})
    )
    assert "declares no raw schema migration" in _failure(
        _execute("klaviyo", _resource(env, "klaviyo"))
    )
    assert f"{EXCLUSIVE_RESOURCE}=shopify-orders" in _failure(
        _execute("shopify_orders", {})
    )
    assert "shopify_orders_raw" in _schemata(database)


def test_job_never_retries_runs_in_work_lane_and_is_not_startable() -> None:
    assert WORK_LANE.items() <= module.job.tags.items()
    assert module.job.tags["dagster/max_retries"] == "0"
    assert module.job.tags["dagster/max_runtime"] == str(module.MAX_SECONDS)
    assert not (STARTABLE.keys() & module.job.tags.keys())
    assert EXCLUSIVE_RESOURCE not in module.job.tags


FPS = {"shopify_orders": "aaa", "veracore.oms": "bbb"}


def _requested(decision: module.Decision) -> dict[str, str | None]:
    return {
        request.tags[module.FINGERPRINT_TAG].split(":")[0]: request.run_key
        for request in decision.requests
    }


def test_decide_tracks_cursor_and_retries_up_to_three_times() -> None:
    first = module.decide(FPS, {}, {})
    assert _requested(first) == {
        "shopify_orders": "shopify_orders:aaa:1",
        "veracore.oms": "veracore.oms:bbb:1",
    }
    assert first.cursor == {}

    done = module.decide(
        FPS, {}, {"shopify_orders:aaa": [SUCCESS], "veracore.oms:bbb": [SUCCESS]}
    )
    assert done.requests == []
    assert done.cursor == FPS

    retry = module.decide(
        FPS, {"veracore.oms": "bbb"}, {"shopify_orders:aaa": [FAILURE]}
    )
    assert _requested(retry) == {"shopify_orders": "shopify_orders:aaa:2"}

    exhausted = {"shopify_orders:aaa": [FAILURE, FAILURE, FAILURE]}
    assert module.decide(FPS, {"veracore.oms": "bbb"}, exhausted).requests == []

    waiting = module.decide(
        FPS, {"veracore.oms": "bbb"}, {"shopify_orders:aaa": [QUEUED]}
    )
    assert waiting.requests == []
    assert waiting.cursor == {"veracore.oms": "bbb"}


def test_sensor_ships_running_every_thirty_seconds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = _environment(tmp_path, monkeypatch, TWO)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    assert sensor.default_status == dg.DefaultSensorStatus.RUNNING
    assert sensor.minimum_interval_seconds == 30


def test_first_tick_requests_only_sources_with_migrations(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    all_sources = tmp_path / "all"
    all_sources.mkdir()
    orders_load = load(monkeypatch, all_sources).resolve_job_def("shopify_orders_load")
    _ = _environment(tmp_path, monkeypatch, TWO)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    with dg.instance_for_test() as instance:
        result = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))

    requests = list(result.run_requests or [])
    assert len(requests) == 1
    orders = requests[0]
    assert orders.tags[EXCLUSIVE_RESOURCE] == orders_load.tags[EXCLUSIVE_RESOURCE]
    expected_fp = module.fingerprint(renames_for_source("shopify_orders"))
    assert orders.tags[module.FINGERPRINT_TAG] == f"shopify_orders:{expected_fp}"


def test_definitions_omit_job_and_sensor_without_migrations(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = _environment(tmp_path, monkeypatch, KLAVIYO)
    loaded = module.defs()
    assert list(loaded.jobs or []) == []
    assert list(loaded.sensors or []) == []


def test_sensor_tick_and_migrate_source_publish_payload_free_pending_status(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch, TWO)
    status_file = tmp_path / "artifacts" / "raw-migrations-pending.json"
    monkeypatch.setenv(MIGRATION_STATUS_VARIABLE, str(status_file))
    full_env = {**env, MIGRATION_STATUS_VARIABLE: str(status_file)}

    where = target(full_env, "shopify_orders")
    legacy = where.source_pipeline("shopify_orders_raw")
    _ = legacy.extract(dlt.resource([{"secret_row": "do-not-leak"}], name="orders"))

    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)
    with dg.instance_for_test() as instance:
        _ = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))

    raw_text = status_file.read_text(encoding="utf-8")
    assert "do-not-leak" not in raw_text
    assert str(where.root) not in raw_text
    assert json.loads(raw_text) == {"pending_sources": ["shopify_orders"]}

    with pytest.raises(MigrationConflictError, match="pending"):
        _ = migrate_source(full_env, "shopify_orders")
    assert json.loads(status_file.read_text(encoding="utf-8")) == {
        "pending_sources": ["shopify_orders"]
    }

    _ = legacy.normalize()
    _ = legacy.load()
    _ = migrate_source(full_env, "shopify_orders")
    assert json.loads(status_file.read_text(encoding="utf-8")) == {
        "pending_sources": []
    }
