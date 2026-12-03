"""``raw_upgrade`` and the sensor that starts it after an upgrade (ADR 0074)."""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import dagster as dg
import dlt
import pytest
from analytics_client_config import MIGRATION_STATUS_VARIABLE
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE, WORK_LANE

from analytics_ingestion import upgrade_preview
from analytics_ingestion.client import client_config
from analytics_ingestion.declared_columns import DECLARED
from analytics_ingestion.defs import raw_upgrade as module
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
_IMPACT = "  impact_radius:\n    history_start: 2026-01-01\n"
IMPACT_RADIUS = "sources:\n" + _IMPACT
VERACORE_A = "sources:\n  veracore:\n    a:\n      history_start: 2026-01-01\n"
SUCCESS = dg.DagsterRunStatus.SUCCESS
FAILURE = dg.DagsterRunStatus.FAILURE
QUEUED = dg.DagsterRunStatus.QUEUED
OLDER = {"shop_id", "order_id"}


def environment(
    root: Path, monkeypatch: pytest.MonkeyPatch, body: str = ORDERS
) -> dict[str, str]:
    env = write_environment(monkeypatch, root, body)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return env


def older_orders(env: Mapping[str, str], dataset: str = "raw_shopify_orders") -> Path:
    """Load ``orders`` into ``dataset`` with two of its declared columns, as
    an older release would have; the local DuckDB file."""
    where = target(env, "shopify_orders")
    hints = DECLARED["shopify_orders"]["orders"]
    rows = dlt.resource(
        [{"shop_id": "s", "order_id": "o"}],
        name="orders",
        columns={name: hints[name] for name in OLDER},
    )
    _ = open_writes(where.source_pipeline(dataset)).run(rows)
    return where.duckdb_path


def _orders_columns(database: Path, schema: str = "raw_shopify_orders") -> set[str]:
    rows = raw_rows(
        database,
        "select column_name from information_schema.columns "
        f"where table_schema = '{schema}' and table_name = 'orders'",
    )
    return {str(name) for (name,) in rows}


def _schemata(database: Path) -> set[str]:
    rows = raw_rows(
        database,
        "select schema_name from information_schema.schemata "
        "where catalog_name = current_database()",
    )
    return {str(name) for (name,) in rows}


def _execute(
    source: str, tags: Mapping[str, str], **settings: str
) -> dg.ExecuteInProcessResult:
    config = {"source": source, **settings}
    with dg.instance_for_test() as instance:
        return module.job.execute_in_process(
            run_config={"ops": {module.OP_NAME: {"config": config}}},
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


def _added(result: dg.ExecuteInProcessResult) -> dict[str, list[str]]:
    return cast(dict[str, list[str]], report(result)["added"])


def test_one_run_migrates_then_adds_declared_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env, "shopify_orders_raw")

    result = _execute("shopify_orders", _resource(env, "shopify_orders"))

    assert result.success
    assert "shopify_orders_raw" not in _schemata(database)
    assert raw_rows(database, "select order_id from raw_shopify_orders.orders") == [
        ("o",)
    ]
    assert "retail_location_id" in _orders_columns(database)
    migrated = cast(list[dict[str, object]], report(result)["migrated"])
    assert [item["new_schema"] for item in migrated] == ["raw_shopify_orders"]
    declared = set(DECLARED["shopify_orders"]["orders"])
    assert set(_added(result)["orders"]) == declared - OLDER
    assert report(result)["source"] == "shopify_orders"


def test_an_older_table_gets_the_declared_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env)

    result = _execute("shopify_orders", _resource(env, "shopify_orders"))

    assert result.success
    assert report(result)["migrated"] == []
    declared = set(DECLARED["shopify_orders"]["orders"])
    assert set(_added(result)["orders"]) == declared - OLDER
    assert "retail_location_id" in _orders_columns(database)


def test_a_source_never_loaded_gets_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)

    result = _execute("shopify_orders", _resource(env, "shopify_orders"))

    assert result.success
    assert report(result)["added"] == {}
    assert report(result)["migrated"] == []
    assert not target(env, "shopify_orders").duckdb_path.exists()


def test_a_connection_gets_its_source_s_declared_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch, VERACORE_A)
    where = target(env, "veracore_a")
    hints = DECLARED["veracore"]["offers"]
    first = next(iter(hints))
    rows = dlt.resource([{first: "x"}], name="offers", columns={first: hints[first]})
    _ = open_writes(where.source_pipeline("raw_veracore_a")).run(rows)
    tags = _resource(env, "veracore.a")

    result = _execute("veracore.a", tags)

    assert tags == {EXCLUSIVE_RESOURCE: "veracore-a"}
    assert result.success
    assert set(_added(result)["offers"]) == set(hints) - {first}
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)
    with dg.instance_for_test() as instance:
        tick = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))
    [request] = tick.run_requests or []
    assert request.tags[EXCLUSIVE_RESOURCE] == "veracore-a"
    assert request.tags[module.FINGERPRINT_TAG].startswith("veracore.a:")


def test_run_refuses_unlisted_stepless_and_untagged_runs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch, ORDERS + _IMPACT)
    database = older_orders(env, "shopify_orders_raw")

    assert "client.yaml doesn't turn klaviyo on" in _failure(
        _execute("klaviyo", {EXCLUSIVE_RESOURCE: "klaviyo"})
    )
    assert "impact_radius declares no raw schema migration and no columns" in _failure(
        _execute("impact_radius", _resource(env, "impact_radius"))
    )
    for tags in ({}, {EXCLUSIVE_RESOURCE: "klaviyo"}):
        assert f"{EXCLUSIVE_RESOURCE}=shopify-orders" in _failure(
            _execute("shopify_orders", tags)
        )
    assert "shopify_orders_raw" in _schemata(database)
    assert _orders_columns(database, "shopify_orders_raw") == OLDER | {
        "_dlt_load_id",
        "_dlt_id",
    }


def test_a_migration_conflict_fails_without_retry_and_adds_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env)
    # Both the legacy and the current schema hold data: nothing says which wins.
    _ = older_orders(env, "shopify_orders_raw")

    message = _failure(_execute("shopify_orders", _resource(env, "shopify_orders")))

    assert "shopify_orders_raw" in message
    assert "retail_location_id" not in _orders_columns(database)


def test_a_preview_reports_the_plan_and_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env, "shopify_orders_raw")
    tags = _resource(env, "shopify_orders")

    result = _execute("shopify_orders", tags, mode="preview")

    assert result.success
    assert set(report(result)) == set(module.METADATA["preview"])
    plan = cast(dict[str, object], report(result)["plan"])
    [migration] = cast(list[dict[str, object]], plan["migrations"])
    assert migration["action"] == "migrate"
    assert cast(dict[str, int], migration["legacy_rows"])["orders"] == 1
    declared = set(DECLARED["shopify_orders"]["orders"])
    assert set(cast(dict[str, list[str]], plan["add"])["orders"]) == declared - OLDER
    assert _schemata(database) >= {"shopify_orders_raw"}
    assert "raw_shopify_orders" not in _schemata(database)

    # Loaded under both names: the plan counts each copy and adds nothing.
    _ = older_orders(env)
    result = _execute("shopify_orders", tags, mode="preview")
    plan = cast(dict[str, object], report(result)["plan"])
    [migration] = cast(list[dict[str, object]], plan["migrations"])
    assert migration["action"] == "conflict"
    assert cast(dict[str, int], migration["current_rows"])["orders"] == 1
    assert plan["add"] == {}


def test_keeping_the_legacy_copy_settles_a_conflict_then_adds_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env)
    _ = older_orders(env, "shopify_orders_raw")
    tags = _resource(env, "shopify_orders")

    result = _execute("shopify_orders", tags, on_conflict="keep_legacy")

    assert result.success
    assert set(report(result)) == set(module.METADATA["apply"])
    [migrated] = cast(list[dict[str, object]], report(result)["migrated"])
    assert cast(dict[str, int], migrated["replaced"])["orders"] == 1
    assert "shopify_orders_raw" not in _schemata(database)
    assert "retail_location_id" in _orders_columns(database)
    # Settled: the same run again finds nothing to do.
    again = _execute("shopify_orders", tags, on_conflict="keep_legacy")
    assert report(again)["migrated"] == []


def test_the_release_preview_covers_every_source_and_flags_a_conflict(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    env = environment(tmp_path, monkeypatch, TWO)
    _ = older_orders(env, "shopify_orders_raw")

    assert upgrade_preview.main() == 0
    printed = cast(dict[str, dict[str, object]], json.loads(capsys.readouterr().out))
    assert sorted(printed) == ["klaviyo", "shopify_orders"]
    [migration] = cast(list[dict[str, object]], printed["shopify_orders"]["migrations"])
    assert migration["action"] == "migrate"
    assert printed["klaviyo"] == {"add": {}, "migrations": []}

    _ = older_orders(env)
    assert upgrade_preview.main() == upgrade_preview.BLOCKED


def test_a_run_queued_for_other_work_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch)
    database = older_orders(env)
    tags = _resource(env, "shopify_orders")
    stale = {**tags, module.FINGERPRINT_TAG: "shopify_orders:stale"}
    current = module.fingerprint(client_config(), "shopify_orders")

    message = _failure(_execute("shopify_orders", stale))

    assert "changed since this run was asked for" in message
    assert "retail_location_id" not in _orders_columns(database)
    asked = {**tags, module.FINGERPRINT_TAG: f"shopify_orders:{current}"}
    assert _execute("shopify_orders", asked).success


def test_job_never_retries_runs_in_work_lane_and_is_startable() -> None:
    assert WORK_LANE.items() <= module.job.tags.items()
    assert module.job.tags["dagster/max_retries"] == "0"
    assert module.job.tags["dagster/max_runtime"] == str(module.MAX_SECONDS)
    assert STARTABLE.items() <= module.job.tags.items()
    assert EXCLUSIVE_RESOURCE not in module.job.tags


# The sensor's decision, from fingerprints, its cursor and earlier runs.

FPS = {"shopify_orders": "aaa", "klaviyo": "bbb"}


def _requested(decision: module.Decision) -> dict[str, str | None]:
    return {
        request.tags[module.FINGERPRINT_TAG].split(":")[0]: request.run_key
        for request in decision.requests
    }


def test_an_empty_cursor_asks_for_every_source_with_a_step() -> None:
    decision = module.decide(FPS, {}, {})

    assert _requested(decision) == {
        "shopify_orders": "shopify_orders:aaa:1",
        "klaviyo": "klaviyo:bbb:1",
    }
    assert decision.cursor == {}


def test_nothing_changed_asks_for_nothing() -> None:
    decision = module.decide(FPS, dict(FPS), {})

    assert decision.requests == []
    assert decision.cursor == FPS


def test_a_successful_run_records_its_fingerprint() -> None:
    runs = {"shopify_orders:aaa": [SUCCESS], "klaviyo:bbb": [SUCCESS]}

    decision = module.decide(FPS, {}, runs)

    assert decision.requests == []
    assert decision.cursor == FPS


def test_a_failed_run_is_retried_up_to_three_times() -> None:
    once = module.decide(FPS, {"klaviyo": "bbb"}, {"shopify_orders:aaa": [FAILURE]})
    assert _requested(once) == {"shopify_orders": "shopify_orders:aaa:2"}

    thrice = {"shopify_orders:aaa": [FAILURE, FAILURE, FAILURE]}
    assert module.decide(FPS, {"klaviyo": "bbb"}, thrice).requests == []


def test_a_waiting_run_is_left_to_finish() -> None:
    decision = module.decide(FPS, {"klaviyo": "bbb"}, {"shopify_orders:aaa": [QUEUED]})

    assert decision.requests == []
    assert decision.cursor == {"klaviyo": "bbb"}


def test_one_changed_source_asks_for_one_run() -> None:
    decision = module.decide(FPS, {"shopify_orders": "old", "klaviyo": "bbb"}, {})

    assert _requested(decision) == {"shopify_orders": "shopify_orders:aaa:1"}
    assert decision.cursor == {"shopify_orders": "old", "klaviyo": "bbb"}


def test_a_source_turned_off_leaves_the_cursor() -> None:
    decision = module.decide({"klaviyo": "bbb"}, dict(FPS), {})

    assert decision.requests == []
    assert decision.cursor == {"klaviyo": "bbb"}


def test_a_fingerprint_changes_with_a_declared_column() -> None:
    before = module.columns_fingerprint(DECLARED["shopify_orders"])
    tables = dict(DECLARED["shopify_orders"])
    tables["orders"] = {
        name: hint
        for name, hint in tables["orders"].items()
        if name != "retail_location_id"
    }

    assert module.columns_fingerprint(tables) != before
    assert module.columns_fingerprint(dict(DECLARED["shopify_orders"])) == before


def test_a_fingerprint_changes_with_a_declared_rename(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = environment(tmp_path, monkeypatch, TWO)
    config = client_config()
    before = module.fingerprint(config, "shopify_orders")

    def no_renames(_source: str, _config: object) -> tuple[()]:
        return ()

    monkeypatch.setattr(module, "renames_for_source", no_renames)

    assert before is not None
    assert module.fingerprint(config, "shopify_orders") not in (None, before)
    # Klaviyo declares columns and no rename, so its fingerprint stays.
    assert module.fingerprint(config, "klaviyo") is not None


# The sensor as Dagster runs it.


def test_the_sensor_ships_running_every_thirty_seconds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = environment(tmp_path, monkeypatch, TWO)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    assert sensor.default_status == dg.DefaultSensorStatus.RUNNING
    assert sensor.minimum_interval_seconds == 30


def test_a_first_tick_asks_with_the_source_s_resource_tag(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    all_sources = tmp_path / "all"
    all_sources.mkdir()
    orders_load = load(monkeypatch, all_sources).resolve_job_def("shopify_orders_load")
    _ = environment(tmp_path, monkeypatch, TWO)
    config = client_config()
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    with dg.instance_for_test() as instance:
        result = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))
        again = sensor.evaluate_tick(
            dg.build_sensor_context(instance=instance, cursor=result.cursor)
        )

    requests = {
        r.tags[module.FINGERPRINT_TAG].split(":")[0]: r
        for r in result.run_requests or []
    }
    assert set(requests) == {"shopify_orders", "klaviyo"}
    orders = requests["shopify_orders"]
    assert orders.tags[EXCLUSIVE_RESOURCE] == orders_load.tags[EXCLUSIVE_RESOURCE]
    for source, request in requests.items():
        assert request.tags[module.FINGERPRINT_TAG] == (
            f"{source}:{module.fingerprint(config, source)}"
        )
    # Nothing ran yet, so a restart asks again under the same keys.
    assert {r.run_key for r in again.run_requests or []} == {
        r.run_key for r in result.run_requests or []
    }


def test_a_successful_run_stops_the_sensor_asking(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = environment(tmp_path, monkeypatch)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    with dg.instance_for_test() as instance:
        first = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))
        [request] = first.run_requests or []
        _ = instance.add_run(
            dg.DagsterRun(
                job_name=module.JOB_NAME,
                run_id="upgraded-orders",
                status=SUCCESS,
                tags=dict(request.tags),
            )
        )
        after = sensor.evaluate_tick(
            dg.build_sensor_context(instance=instance, cursor=first.cursor)
        )

    assert list(after.run_requests or []) == []
    recorded = cast(dict[str, str], json.loads(after.cursor or "{}"))
    assert set(recorded) == {"shopify_orders"}


def test_definitions_omit_job_and_sensor_without_a_step(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = environment(tmp_path, monkeypatch, IMPACT_RADIUS)
    loaded = module.defs()

    assert list(loaded.jobs or []) == []
    assert list(loaded.sensors or []) == []


def test_sensor_tick_publishes_pending_status(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path, monkeypatch, TWO)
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
