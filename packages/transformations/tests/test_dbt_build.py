import logging
import os
import shutil
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from analytics_client_config.run_tags import LOADS_RAW
from dulwich import porcelain

from analytics_transformations.client_project import ProjectError
from analytics_transformations.defs import dbt_build as module
from tests.client_files import CHECK_CLIENT, write_client
from tests.client_repository import (
    AUTHOR,
    DBT,
    dbt_env,
    mounted_env,
    toolkit_repository,
)
from tests.model_build import rows
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

# A build runs every model and test the check client enables.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")

START = datetime(2026, 11, 20, 12, tzinfo=UTC)
# No history load runs; Dagster was asked about them after every run here.
NO_HISTORY = module.Backfills(frozenset(), (), START + timedelta(hours=1))


def _run(
    job: str,
    minutes: int,
    location: str | None = "ingestion",
    *,
    loads_raw: bool = False,
) -> module.FinishedRun:
    return module.FinishedRun(
        run_id=f"{job}-{minutes}",
        job=job,
        location=location,
        tags=LOADS_RAW if loads_raw else {},
        updated=START + timedelta(minutes=minutes),
    )


def test_a_successful_load_asks_for_one_build() -> None:
    runs = [
        _run("klaviyo_load", 2, loads_raw=True),
        _run("shopify_orders_load", 5, loads_raw=True),
    ]
    decision = module.decide(runs, START.isoformat(), False, NO_HISTORY)

    assert isinstance(decision.request, dg.RunRequest)
    assert decision.request.run_key == "dbt_build:shopify_orders_load-5"
    assert decision.request.run_config == {}
    assert decision.request.tags == {
        "analytics/after-loads": "klaviyo_load, shopify_orders_load"
    }
    assert decision.cursor == (START + timedelta(minutes=5)).isoformat()


def test_only_ingestion_raw_loads_ask_for_a_build() -> None:
    runs = [
        _run("dbt_build", 3, location="transformations", loads_raw=True),
        _run("__ASSET_JOB", 4, location="transformations"),
        _run("raw_look", 5),
        _run("google_sheets_tabs", 5),
        _run("source_check", 5),
        _run("source_check_drop", 5),
        _run("source_drop", 5),
        _run("source_table_drop", 5),
        _run("scaffold_check", 6),
        _run("raw_upgrade", 8),
    ]
    decision = module.decide(runs, START.isoformat(), False, NO_HISTORY)

    assert isinstance(decision.request, dg.SkipReason)
    # Each run is looked at once, even when it asks for nothing.
    assert decision.cursor == (START + timedelta(minutes=8)).isoformat()


def test_history_trim_leaves_the_linked_build_to_the_caller() -> None:
    decision = module.decide(
        [_run("source_history_trim", 3), _run("source_history_trim", 4)],
        START.isoformat(),
        False,
        NO_HISTORY,
    )

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == (START + timedelta(minutes=4)).isoformat()


def test_a_waiting_build_covers_newer_loads() -> None:
    decision = module.decide(
        [_run("klaviyo_load", 2, loads_raw=True)], START.isoformat(), True, NO_HISTORY
    )

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == (START + timedelta(minutes=2)).isoformat()


def test_nothing_new_keeps_the_cursor() -> None:
    decision = module.decide([], START.isoformat(), False, NO_HISTORY)

    assert isinstance(decision.request, dg.SkipReason)
    assert decision.cursor == START.isoformat()


def test_the_first_tick_watches_from_now() -> None:
    before = datetime.now(UTC)
    with dg.instance_for_test() as instance:
        context = dg.build_sensor_context(instance=instance)
        sensor = module.build_definitions(True).resolve_sensor_def(module.SENSOR_NAME)
        result = sensor.evaluate_tick(context)

    assert result.run_requests == []
    assert result.cursor is not None
    assert datetime.fromisoformat(result.cursor) >= before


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


def test_toolkit_staging_refuses_to_replace_its_ownership_comment(
    tmp_path: Path,
) -> None:
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    project = tmp_path / "project"
    _ = shutil.copytree(DBT, project, ignore=shutil.ignore_patterns("target", "logs"))
    model = project / "models/staging/shopify_orders/stg_shopify_orders__orders.sql"
    _ = model.write_text(
        "{{ config(persist_docs={'relation': true}) }}\n" + model.read_text()
    )
    with pytest.raises(dg.Failure, match="persist_docs.relation"):
        module.build({**dbt_env(tmp_path), "DBT_PROJECT_DIR": str(project)})


def test_a_failed_build_raises(tmp_path: Path) -> None:
    env = {**dbt_env(tmp_path), "DBT_PROJECT_DIR": str(tmp_path / "missing")}

    with pytest.raises(dg.Failure, match="dbt .+ failed"):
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


SAMPLE_CLIENT = Path(__file__).parents[3] / "examples/sample-client/transform"


def _output_metadata(
    result: dg.ExecuteInProcessResult,
) -> Mapping[str, dg.MetadataValue]:
    [output] = [
        event
        for event in result.all_node_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    return output.step_output_data.metadata


def _warnings(instance: dg.DagsterInstance, run_id: str) -> list[str]:
    return [
        entry.user_message
        for entry in instance.all_logs(run_id)
        if entry.level == logging.WARNING and "have not loaded" in entry.user_message
    ]


def _write_loaded(database: Path) -> None:
    """Every Shopify orders raw table, as a load leaves them."""
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    with duckdb.connect(str(database)) as con:
        _ = con.execute(
            "create table raw_shopify_orders.order_ids (shop_id text, order_id text)"
        )


def _two_sources(tmp_path: Path) -> dict[str, str]:
    """Shopify orders, loaded, and Klaviyo, turned on but never loaded."""
    _write_loaded(tmp_path / "warehouse.duckdb")
    return {
        **dbt_env(tmp_path),
        **write_client(tmp_path / "config", "shopify_orders", "klaviyo"),
    }


def _views(database: Path) -> set[str]:
    found = rows(
        database,
        "select table_name from information_schema.tables"
        " where table_schema = 'local_staging'",
    )
    return {str(row[0]) for row in found}


def test_build_leaves_out_toolkit_staging_whose_raw_tables_never_loaded(
    tmp_path: Path,
) -> None:
    env = _two_sources(tmp_path)

    built = module.build(env)

    assert built.skipped.tables
    assert {table.split(".")[0] for table in built.skipped.tables} == {"source:klaviyo"}
    assert "model.analytics_toolkit.stg_klaviyo__events" in built.skipped.models
    assert all("klaviyo" in model for model in built.skipped.models)
    found = _views(tmp_path / "warehouse.duckdb")
    assert "stg_shopify_orders__orders" in found
    assert not [view for view in found if "klaviyo" in view]


def test_build_leaves_out_only_the_missing_table(tmp_path: Path) -> None:
    _write_loaded(tmp_path / "warehouse.duckdb")
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        _ = con.execute("drop table raw_shopify_orders.orders__transactions")

    built = module.build(dbt_env(tmp_path))

    assert built.skipped.tables == ("source:shopify_orders.orders__transactions",)
    assert "model.analytics_toolkit.stg_shopify_orders__transactions" in (
        built.skipped.models
    )
    found = _views(tmp_path / "warehouse.duckdb")
    assert "stg_shopify_orders__orders" in found
    assert "stg_shopify_orders__transactions" not in found


def test_a_client_model_on_skipped_staging_still_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = _two_sources(tmp_path)
    repo = tmp_path / "client"
    _ = shutil.copytree(SAMPLE_CLIENT, repo / "transform")
    _ = (repo / "transform/models/marts/fct_events.sql").write_text(
        "{{ config(contract={'enforced': false}) }}\n"
        "select * from {{ ref('analytics_toolkit', 'stg_klaviyo__events') }}\n"
    )
    _ = porcelain.init(str(repo))
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"client", author=AUTHOR, sign=False)
    for key, value in {
        **env,
        "DBT_PROJECT_DIR": str(tmp_path / "missing"),
        "ANALYTICS_CLIENT_REPO": str(repo),
        "ANALYTICS_CLIENT_DBT_FOLDER": "transform",
        "ANALYTICS_TOOLKIT_DBT": str(DBT),
    }.items():
        monkeypatch.setenv(key, value)

    with pytest.raises(dg.Failure, match="model.sample_client.fct_events"):
        _ = module.build(dict(os.environ))


def test_the_build_job_reports_what_it_left_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for key, value in _two_sources(tmp_path).items():
        monkeypatch.setenv(key, value)
    job = module.build_definitions(False).resolve_job_def(module.JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance)
        logged = _warnings(instance, result.run_id)

    assert result.success
    metadata = _output_metadata(result)
    tables = metadata["skipped_raw_tables"]
    models = metadata["skipped_models"]
    assert isinstance(tables, dg.JsonMetadataValue)
    assert isinstance(models, dg.JsonMetadataValue)
    assert tables.data
    assert all("klaviyo" in table for table in tables.data)
    assert "model.analytics_toolkit.stg_klaviyo__events" in (models.data or [])
    assert len(logged) == 1
    assert "source:klaviyo" in logged[0]


def test_a_build_with_everything_loaded_reports_no_skips(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _write_loaded(tmp_path / "warehouse.duckdb")
    for key, value in dbt_env(tmp_path).items():
        monkeypatch.setenv(key, value)
    job = module.build_definitions(False).resolve_job_def(module.JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance)
        logged = _warnings(instance, result.run_id)

    metadata = _output_metadata(result)
    assert metadata["skipped_raw_tables"] == dg.MetadataValue.json([])
    assert metadata["skipped_models"] == dg.MetadataValue.json([])
    assert result.success
    assert logged == []


def test_build_leaves_out_toolkit_staging_whose_raw_file_is_missing(
    tmp_path: Path,
) -> None:
    root = tmp_path / "ingestion"
    raw = root / "shopify_orders/local/shopify_orders.duckdb"
    raw.parent.mkdir(parents=True)
    _write_loaded(raw)
    env = {**_two_sources(tmp_path), "DBT_RAW_ROOT": str(root)}
    (tmp_path / "warehouse.duckdb").unlink()

    built = module.build(env)

    assert {table.split(".")[0] for table in built.skipped.tables} == {"source:klaviyo"}
    found = _views(tmp_path / "warehouse.duckdb")
    assert "stg_shopify_orders__orders" in found
    assert not [view for view in found if "klaviyo" in view]


@pytest.mark.usefixtures("schema_renames")
def test_build_fails_fast_when_legacy_schema_is_unmigrated(tmp_path: Path) -> None:
    _write_loaded(tmp_path / "warehouse.duckdb")
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        _ = con.execute("create schema shopify_orders_raw")

    with pytest.raises(dg.Failure, match="raw_upgrade"):
        _ = module.build(dbt_env(tmp_path))


@pytest.mark.usefixtures("schema_renames")
def test_build_fails_fast_when_local_connection_file_is_unmigrated(
    tmp_path: Path,
) -> None:
    root = tmp_path / "ingestion"
    legacy = root / "oms" / "local" / "oms.duckdb"
    legacy.parent.mkdir(parents=True)
    duckdb.connect(str(legacy)).close()
    env = {
        **dbt_env(tmp_path),
        **write_client(tmp_path / "config", "veracore"),
        "DBT_RAW_ROOT": str(root),
    }

    with pytest.raises(dg.Failure, match="raw_upgrade"):
        _ = module.build(env)
