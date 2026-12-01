import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from dulwich import porcelain

from analytics_transformations.client_project import ProjectError
from analytics_transformations.defs import dbt_build as module
from tests.client_files import CHECK_CLIENT
from tests.client_repository import (
    AUTHOR,
    DBT,
    dbt_env,
    mounted_env,
    toolkit_repository,
)
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

# A build runs every model and test the check client enables.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")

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
    runs = [_run("klaviyo_load", 2), _run("shopify_orders_load", 5)]
    decision = module.decide(runs, START.isoformat(), build_waiting=False)

    assert isinstance(decision.request, dg.RunRequest)
    assert decision.request.run_key == "dbt_build:shopify_orders_load-5"
    assert decision.request.run_config == {}
    assert decision.request.tags == {
        "analytics/after-loads": "klaviyo_load, shopify_orders_load"
    }
    assert decision.cursor == (START + timedelta(minutes=5)).isoformat()


def test_runs_that_write_no_raw_data_ask_for_none() -> None:
    runs = [
        _run("dbt_build", 3, location="transformations"),
        _run("dbt_docs", 4, location="transformations"),
        _run("scaffold_check", 6),
        _run("raw_columns_add", 7),
    ]
    decision = module.decide(runs, START.isoformat(), build_waiting=False)

    assert isinstance(decision.request, dg.SkipReason)
    # Each run is looked at once, even when it asks for nothing.
    assert decision.cursor == (START + timedelta(minutes=7)).isoformat()


def test_history_trim_leaves_the_linked_build_to_the_caller() -> None:
    decision = module.decide(
        [_run("source_history_trim", 3), _run("source_history_trim", 4)],
        START.isoformat(),
        build_waiting=False,
    )

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == (START + timedelta(minutes=4)).isoformat()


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


def test_build_builds_the_project_in_the_environment_namespace(
    tmp_path: Path,
) -> None:
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)

    module.build(dbt_env(tmp_path))

    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        found = con.execute(
            "select count(*) from local_staging.stg_shopify_orders__orders"
        ).fetchone()
    assert found is not None
    assert found[0] == len(GOOD_ORDERS)


def test_a_failed_build_raises(tmp_path: Path) -> None:
    env = {**dbt_env(tmp_path), "DBT_PROJECT_DIR": str(tmp_path / "missing")}

    with pytest.raises(dg.Failure, match="dbt build failed"):
        module.build(env)


def test_a_failed_build_names_every_failed_model_first(tmp_path: Path) -> None:
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    project = tmp_path / "project"
    _ = shutil.copytree(DBT, project, ignore=shutil.ignore_patterns("target", "logs"))
    for name in ("broken_one", "broken_two"):
        _ = (project / "models" / "staging" / f"{name}.sql").write_text(
            f"select * from not_a_table_{name}\n"
        )
    env = {**dbt_env(tmp_path), "DBT_PROJECT_DIR": str(project)}

    with pytest.raises(dg.Failure) as raised:
        module.build(env)

    reason = raised.value.description or ""
    assert reason.startswith("dbt build failed with exit code 1; failed: ")
    assert "model.analytics_toolkit.broken_one" in reason[:1200]
    assert "model.analytics_toolkit.broken_two" in reason[:1200]
    assert "model.analytics_toolkit.broken_one: " in reason


@pytest.fixture
def mounted_repo(tmp_path: Path) -> Path:
    return toolkit_repository(tmp_path)


def test_build_reads_the_latest_commit_of_a_mounted_repository(
    tmp_path: Path, mounted_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    for key, value in mounted_env(tmp_path, mounted_repo).items():
        monkeypatch.setenv(key, value)
    job = module.build_definitions(False).resolve_job_def(module.JOB_NAME)

    assert job.execute_in_process().success
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        found = con.execute(
            "select count(*) from local_staging.stg_shopify_orders__orders"
        ).fetchone()
    assert found is not None
    assert found[0] == len(GOOD_ORDERS)


def test_pinned_build_uses_the_approved_commit_and_settings(
    tmp_path: Path, mounted_repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = mounted_repo / "client.yaml"
    _ = shutil.copyfile(CHECK_CLIENT, config)
    model = (
        mounted_repo
        / "transform/models/staging/shopify_orders/stg_shopify_orders__orders.sql"
    )
    porcelain.add(mounted_repo, paths=[str(config)])
    approved = porcelain.commit(
        mounted_repo, message=b"approved", author=AUTHOR, sign=False
    ).decode()
    # Neither this newer model nor the mounted settings should affect the build.
    _ = model.write_text("not valid SQL\n")
    _ = config.write_text(config.read_text().split("sources:")[0] + "sources: {}\n")
    porcelain.add(mounted_repo, paths=[str(model), str(config)])
    _ = porcelain.commit(mounted_repo, message=b"later", author=AUTHOR, sign=False)
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    for key, value in mounted_env(tmp_path, mounted_repo).items():
        monkeypatch.setenv(key, value)
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(config))
    job = module.build_definitions(False).resolve_job_def(module.JOB_NAME)

    result = job.execute_in_process(
        run_config={"ops": {"build_dbt_project": {"config": {"ref": approved}}}}
    )

    assert result.success
    [output] = [
        event
        for event in result.all_node_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    assert output.step_key == "build_dbt_project"
    assert output.step_output_data.output_name == "result"
    assert output.step_output_data.metadata["commit"] == dg.MetadataValue.text(approved)
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        assert con.execute(
            "select count(*) from local_staging.stg_shopify_orders__orders"
        ).fetchone() == (len(GOOD_ORDERS),)


@pytest.mark.parametrize(
    ("case", "message"),
    [("", "not a branch, tag or commit ID"), ("commit", "no client.yaml")],
)
def test_pinned_build_does_not_fall_back(
    tmp_path: Path, mounted_repo: Path, case: str, message: str
) -> None:
    # The repository's one commit holds no client.yaml.
    with pytest.raises(ProjectError, match=message):
        _ = module.build(mounted_env(tmp_path, mounted_repo), "HEAD" if case else "")


def test_dbt_build_may_be_started_by_hand() -> None:
    job = module.build_definitions(False).resolve_job_def(module.JOB_NAME)

    assert job.tags.get("analytics/startable") == "true"
    assert job.description
