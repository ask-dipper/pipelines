import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from dulwich import porcelain

from analytics_transformations.defs import dbt_build as module
from tests.client_files import CHECK_CLIENT
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

# A build runs every model and test the check client enables.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")

DBT = Path(__file__).parents[1] / "dbt"
START = datetime(2026, 11, 20, 12, tzinfo=UTC)


def _run(
    job: str, minutes: int, location: str | None = "ingestion"
) -> module.FinishedRun:
    return module.FinishedRun(
        run_id=f"{job}-{minutes}",
        job=job,
        location=location,
        updated=START + timedelta(minutes=minutes),
    )


def test_a_successful_load_asks_for_one_build() -> None:
    runs = [_run("klaviyo_load", 2), _run("shopify_orders_dlt_load", 5)]
    decision = module.decide(runs, START.isoformat(), build_waiting=False)

    assert isinstance(decision.request, dg.RunRequest)
    assert decision.request.run_key == "dbt_build:shopify_orders_dlt_load-5"
    assert decision.request.tags == {
        "analytics/after-loads": "klaviyo_load, shopify_orders_dlt_load"
    }
    assert decision.cursor == (START + timedelta(minutes=5)).isoformat()


def test_runs_that_write_no_raw_data_ask_for_none() -> None:
    runs = [
        _run("dbt_build", 3, location="transformations"),
        _run("dbt_docs", 4, location="transformations"),
        _run("scaffold_check", 6),
    ]
    decision = module.decide(runs, START.isoformat(), build_waiting=False)

    assert isinstance(decision.request, dg.SkipReason)
    # Each run is looked at once, even when it asks for nothing.
    assert decision.cursor == (START + timedelta(minutes=6)).isoformat()


def test_a_waiting_build_covers_newer_loads() -> None:
    decision = module.decide(
        [_run("klaviyo_load", 2)], START.isoformat(), build_waiting=True
    )

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == (START + timedelta(minutes=2)).isoformat()


def test_nothing_new_keeps_the_cursor() -> None:
    decision = module.decide([], START.isoformat(), build_waiting=False)

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == START.isoformat()


def test_the_first_tick_watches_from_now() -> None:
    before = datetime.now(UTC)
    decision = module.decide([_run("klaviyo_load", 2)], None, build_waiting=False)

    assert isinstance(decision.request, dg.SkipReason)
    assert datetime.fromisoformat(decision.cursor) >= before


def test_a_tick_reads_the_instance() -> None:
    with dg.instance_for_test() as instance:
        context = dg.build_sensor_context(instance=instance, cursor=START.isoformat())
        sensor = module.build_definitions(True).resolve_sensor_def(module.SENSOR_NAME)
        result = sensor.evaluate_tick(context)

    assert result.run_requests == []
    assert result.cursor == START.isoformat()


@pytest.mark.parametrize(
    ("build_after_loads", "status"),
    [
        (True, dg.DefaultSensorStatus.RUNNING),
        (False, dg.DefaultSensorStatus.STOPPED),
    ],
)
def test_client_yaml_decides_whether_the_sensor_runs(
    build_after_loads: bool, status: dg.DefaultSensorStatus
) -> None:
    defs = module.build_definitions(build_after_loads)

    assert defs.resolve_sensor_def(module.SENSOR_NAME).default_status == status
    assert defs.resolve_job_def(module.JOB_NAME).name == module.JOB_NAME


def _env(tmp_path: Path) -> dict[str, str]:
    return {
        # A dbt build resets the process's time zone from the environment it
        # was given, and tests run in the zone conftest.py sets.
        "TZ": os.environ["TZ"],
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_CLIENT_CONFIG": str(CHECK_CLIENT),
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
        "DBT_PROJECT_DIR": str(DBT),
        "DBT_PROFILES_DIR": str(DBT),
        "SHOPIFY_ORDERS_DATASET": "raw",
    }


def test_build_builds_the_project_in_the_environment_namespace(
    tmp_path: Path,
) -> None:
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)

    module.build(_env(tmp_path))

    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        found = con.execute(
            "select count(*) from local_staging.stg_shopify_orders__orders"
        ).fetchone()
    assert found is not None
    assert found[0] == len(GOOD_ORDERS)


def test_a_failed_build_raises(tmp_path: Path) -> None:
    env = {**_env(tmp_path), "DBT_PROJECT_DIR": str(tmp_path / "missing")}

    with pytest.raises(RuntimeError, match="dbt build failed"):
        module.build(env)


def test_build_reads_the_latest_commit_of_a_mounted_repository(
    tmp_path: Path,
) -> None:
    repo = tmp_path / "client"
    _ = porcelain.init(str(repo))
    _ = shutil.copytree(
        DBT, repo / "transform", ignore=shutil.ignore_patterns("target", "logs")
    )
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    commit = porcelain.commit(
        str(repo), message=b"project", author=b"Test <t@example.com>", sign=False
    )
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    env = {
        **_env(tmp_path),
        "DBT_PROJECT_DIR": str(tmp_path / "missing"),
        "ANALYTICS_CLIENT_REPO": str(repo),
        "ANALYTICS_CLIENT_DBT_FOLDER": "transform",
    }

    assert module.build(env) == commit.decode()
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        found = con.execute(
            "select count(*) from local_staging.stg_shopify_orders__orders"
        ).fetchone()
    assert found is not None
    assert found[0] == len(GOOD_ORDERS)


def test_dbt_build_may_be_started_by_hand() -> None:
    job = module.build_definitions(False).resolve_job_def(module.JOB_NAME)

    assert job.tags.get("analytics/startable") == "true"
    assert job.description
