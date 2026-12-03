"""``raw_columns_add`` and the sensor that starts it after an upgrade (ADR 0066)."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import cast

import dagster as dg
import dlt
import pytest
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, WORK_LANE

from analytics_ingestion.declared_columns import DECLARED
from analytics_ingestion.defs import raw_columns as module
from analytics_ingestion.defs import raw_migrations
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.source_data import owned
from tests.dagster_runs import report
from tests.duckdb_reads import raw_rows
from tests.source_environment import write_environment
from tests.test_source_contract import load

ORDERS = "sources:\n  shopify_orders:\n    history_start: 2026-01-01\n"
TWO = ORDERS + "  klaviyo:\n    history_start: 2026-01-01\n"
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


def _older_orders(env: Mapping[str, str]) -> Path:
    """Load ``orders`` with two of its declared columns, as an older
    release would have; the local DuckDB file."""
    where = target(env, "shopify_orders")
    pipeline = where.source_pipeline("raw_shopify_orders")
    hints = DECLARED["shopify_orders"]["orders"]
    kept = {name: hints[name] for name in ("shop_id", "order_id")}
    rows = dlt.resource(
        [{"shop_id": "s", "order_id": "o"}], name="orders", columns=kept
    )
    _ = open_writes(pipeline).run(rows)
    return where.duckdb_path


def _orders_columns(database: Path) -> set[str]:
    rows = raw_rows(
        database,
        "select column_name from information_schema.columns "
        "where table_schema = 'raw_shopify_orders' and table_name = 'orders'",
    )
    return {str(name) for (name,) in rows}


def _execute(source: str, tags: Mapping[str, str]) -> dg.ExecuteInProcessResult:
    with dg.instance_for_test() as instance:
        return module.job.execute_in_process(
            run_config={"ops": {"add_raw_columns": {"config": {"source": source}}}},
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


def test_an_older_table_gets_the_declared_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch)
    database = _older_orders(env)

    result = _execute("shopify_orders", _resource(env, "shopify_orders"))

    assert result.success
    declared = set(DECLARED["shopify_orders"]["orders"])
    added = report(result)["added"]
    assert isinstance(added, dict)
    assert set(cast(list[str], added["orders"])) == declared - {"shop_id", "order_id"}
    assert "retail_location_id" in _orders_columns(database)
    assert report(result)["source"] == "shopify_orders"


def test_a_source_never_loaded_gets_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch)

    result = _execute("shopify_orders", _resource(env, "shopify_orders"))

    assert result.success
    assert report(result)["added"] == {}
    assert not target(env, "shopify_orders").duckdb_path.exists()


VERACORE_A = "sources:\n  veracore:\n    a:\n      history_start: 2026-01-01\n"


def test_a_connection_gets_its_source_s_declared_columns(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch, VERACORE_A)
    where = target(env, "veracore_a")
    hints = DECLARED["veracore"]["offers"]
    first = next(iter(hints))
    rows = dlt.resource([{first: "x"}], name="offers", columns={first: hints[first]})
    _ = open_writes(where.source_pipeline("raw_veracore_a")).run(rows)
    tags = _resource(env, "veracore.a")

    result = _execute("veracore.a", tags)

    assert tags == {EXCLUSIVE_RESOURCE: "veracore-a"}
    assert result.success
    added = report(result)["added"]
    assert isinstance(added, dict)
    assert set(cast(list[str], added["offers"])) == set(hints) - {first}
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)
    with dg.instance_for_test() as instance:
        tick = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))
    [request] = tick.run_requests or []
    assert request.tags[EXCLUSIVE_RESOURCE] == "veracore-a"
    assert request.tags[module.FINGERPRINT_TAG].startswith("veracore.a:")


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ("klaviyo", "client.yaml doesn't turn klaviyo on"),
        ("impact_radius", "impact_radius declares no columns"),
    ],
)
def test_a_source_it_cannot_serve_is_refused(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str, message: str
) -> None:
    env = _environment(
        tmp_path,
        monkeypatch,
        ORDERS + "  impact_radius:\n    history_start: 2026-01-01\n",
    )

    assert message in _failure(_execute(source, _resource(env, source)))


@pytest.mark.parametrize("tags", [{}, {EXCLUSIVE_RESOURCE: "klaviyo"}])
def test_a_run_without_the_source_s_resource_tag_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, tags: dict[str, str]
) -> None:
    env = _environment(tmp_path, monkeypatch)
    database = _older_orders(env)

    message = _failure(_execute("shopify_orders", tags))

    assert f"{EXCLUSIVE_RESOURCE}=shopify-orders" in message
    assert _orders_columns(database) == {
        "shop_id",
        "order_id",
        "_dlt_load_id",
        "_dlt_id",
    }


def test_the_job_never_retries_and_runs_in_the_work_lane() -> None:
    assert WORK_LANE.items() <= module.job.tags.items()
    assert module.job.tags["dagster/max_retries"] == "0"
    assert EXCLUSIVE_RESOURCE not in module.job.tags


# The sensor's decision, from fingerprints, its cursor and earlier runs.

FPS = {"shopify_orders": "aaa", "klaviyo": "bbb"}


def _requested(decision: module.Decision) -> dict[str, str | None]:
    return {
        request.tags[module.FINGERPRINT_TAG].split(":")[0]: request.run_key
        for request in decision.requests
    }


def test_an_empty_cursor_asks_for_every_enabled_declared_source() -> None:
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
    before = module.fingerprint(DECLARED["shopify_orders"])
    tables = dict(DECLARED["shopify_orders"])
    tables["orders"] = {
        name: hint
        for name, hint in tables["orders"].items()
        if name != "retail_location_id"
    }

    assert module.fingerprint(tables) != before
    assert module.fingerprint(dict(DECLARED["shopify_orders"])) == before


# The sensor as Dagster runs it.


def test_the_sensor_ships_running_every_thirty_seconds(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = _environment(tmp_path, monkeypatch, TWO)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    assert sensor.default_status == dg.DefaultSensorStatus.RUNNING
    assert sensor.minimum_interval_seconds == 30


def test_a_first_tick_asks_with_the_source_s_resource_tag(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    all_sources = tmp_path / "all"
    all_sources.mkdir()
    orders_load = load(monkeypatch, all_sources).resolve_job_def("shopify_orders_load")
    _ = _environment(tmp_path, monkeypatch, TWO)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)

    with dg.instance_for_test() as instance:
        context = dg.build_sensor_context(instance=instance)
        result = sensor.evaluate_tick(context)
        again = sensor.evaluate_tick(
            dg.build_sensor_context(instance=instance, cursor=result.cursor)
        )

    requests = {
        r.tags[module.FINGERPRINT_TAG].split(":")[0]: r
        for r in result.run_requests or []
    }
    assert set(requests) == {"shopify_orders", "klaviyo"}
    orders = requests["shopify_orders"]
    klaviyo = requests["klaviyo"]
    assert orders.tags[EXCLUSIVE_RESOURCE] == orders_load.tags[EXCLUSIVE_RESOURCE]
    assert klaviyo.tags[module.FINGERPRINT_TAG] == (
        f"klaviyo:{module.fingerprint(DECLARED['klaviyo'])}"
    )
    assert orders.tags[module.FINGERPRINT_TAG].startswith("shopify_orders:")
    assert (
        orders.tags[module.FINGERPRINT_TAG]
        != f"shopify_orders:{module.fingerprint(DECLARED['shopify_orders'])}"
    )
    # Nothing ran yet, so a restart asks again under the same keys.
    assert {r.run_key for r in again.run_requests or []} == {
        r.run_key for r in result.run_requests or []
    }


def test_an_unmigrated_schema_fails_add_raw_columns_fast(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = _environment(tmp_path, monkeypatch)
    where = target(env, "shopify_orders")
    legacy = where.source_pipeline("shopify_orders_raw")
    _ = open_writes(legacy).run(
        dlt.resource([{"shop_id": "s", "order_id": "o"}], name="orders")
    )

    message = _failure(_execute("shopify_orders", _resource(env, "shopify_orders")))

    assert "shopify_orders_raw" in message
    assert "raw_migrations_run" in message


def test_sensor_holds_off_while_raw_migrations_run_is_active(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = _environment(tmp_path, monkeypatch, TWO)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)
    migration_job = raw_migrations.defs().resolve_job_def(raw_migrations.JOB_NAME)

    with dg.instance_for_test() as instance:
        _ = instance.add_run(
            dg.DagsterRun(
                job_name=migration_job.name,
                run_id="migrating-orders",
                status=dg.DagsterRunStatus.STARTED,
                tags={raw_migrations.FINGERPRINT_TAG: "shopify_orders:deadbeef"},
            )
        )
        result = sensor.evaluate_tick(dg.build_sensor_context(instance=instance))

    requested = {
        r.tags[module.FINGERPRINT_TAG].split(":")[0] for r in result.run_requests or []
    }
    assert requested == {"klaviyo"}


def test_sensor_rechecks_declared_columns_after_migration_completes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _ = _environment(tmp_path, monkeypatch, ORDERS)
    sensor = module.defs().resolve_sensor_def(module.SENSOR_NAME)
    migration_job = raw_migrations.defs().resolve_job_def(raw_migrations.JOB_NAME)
    pre_upgrade_cursor = (
        f'{{"shopify_orders": "{module.fingerprint(DECLARED["shopify_orders"])}"}}'
    )

    with dg.instance_for_test() as instance:
        upgrade_tick = sensor.evaluate_tick(
            dg.build_sensor_context(instance=instance, cursor=pre_upgrade_cursor)
        )
        [first_req] = upgrade_tick.run_requests or []
        first_fp = first_req.tags[module.FINGERPRINT_TAG].split(":")[1]
        assert first_fp != module.fingerprint(DECLARED["shopify_orders"])

        _ = instance.add_run(
            dg.DagsterRun(
                job_name=module.JOB_NAME,
                run_id="cols-before-migration",
                status=SUCCESS,
                tags={module.FINGERPRINT_TAG: f"shopify_orders:{first_fp}"},
            )
        )
        recorded = sensor.evaluate_tick(
            dg.build_sensor_context(instance=instance, cursor=pre_upgrade_cursor)
        )
        assert list(recorded.run_requests or []) == []

        _ = instance.add_run(
            dg.DagsterRun(
                job_name=migration_job.name,
                run_id="migrated-orders",
                status=SUCCESS,
                tags={raw_migrations.FINGERPRINT_TAG: "shopify_orders:deadbeef"},
            )
        )
        after = sensor.evaluate_tick(
            dg.build_sensor_context(instance=instance, cursor=recorded.cursor)
        )

    [recheck] = after.run_requests or []
    assert recheck.tags[module.FINGERPRINT_TAG].startswith("shopify_orders:")
    assert recheck.tags[module.FINGERPRINT_TAG] != f"shopify_orders:{first_fp}"
