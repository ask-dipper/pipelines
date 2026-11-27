from pathlib import Path

import dagster as dg
import duckdb
import pytest
from analytics_client_config.run_tags import CHECK_LANE, STARTABLE

from analytics_transformations.defs import dbt_check
from analytics_transformations.defs import dbt_check_drop as module
from tests.client_repository import mounted_env, toolkit_repository

SCRATCH = [
    "local_check_orders_staging",
    "local_check_orders_intermediate",
    "local_check_orders_marts",
    "local_check_orders_seeds",
    "local_check_orders_snapshots",
    "local_check_orders_test_failures",
]
# Another check's namespace starts with the same name; the people's
# namespace sits beside them.
KEPT = ["local_check_orders_v2_staging", "local_staging"]


def _settings(name: str) -> dict[str, object]:
    return {"ops": {"drop_dbt_check": {"config": {"name": name}}}}


def _warehouse(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A client repository and a warehouse holding a check's scratch schemas,
    with a table in each, beside schemas the drop must keep."""
    repo = toolkit_repository(tmp_path)
    for key, value in mounted_env(tmp_path, repo).items():
        monkeypatch.setenv(key, value)
    warehouse = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(warehouse)) as con:
        for schema in SCRATCH[:3] + KEPT:
            _ = con.execute(f"create schema {schema}")
            _ = con.execute(f"create table {schema}.orders as select 1 as id")
    return warehouse


def _schemas(warehouse: Path) -> set[str]:
    with duckdb.connect(str(warehouse), read_only=True) as con:
        rows: list[tuple[object, ...]] = con.execute(
            "select schema_name from information_schema.schemata"
        ).fetchall()
    return {str(name) for (name,) in rows}


def _report(result: dg.ExecuteInProcessResult) -> dict[str, object]:
    [output] = [
        event.step_output_data.metadata
        for event in result.all_events
        if event.is_successful_output
    ]
    return {key: value.value for key, value in output.items()}


def test_the_job_drops_every_schema_of_the_namespace_and_nothing_else(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = _warehouse(tmp_path, monkeypatch)

    result = module.job.execute_in_process(run_config=_settings("orders"))

    assert _report(result) == {
        "namespace": "local_check_orders",
        "dropped": SCRATCH[:3],
    }
    assert set(_report(result)) == set(module.METADATA)
    found = _schemas(warehouse)
    assert not found & set(SCRATCH)
    assert set(KEPT) <= found


def test_a_second_drop_finds_nothing_and_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = _warehouse(tmp_path, monkeypatch)
    _ = module.job.execute_in_process(run_config=_settings("orders"))

    again = module.job.execute_in_process(run_config=_settings("orders"))

    assert again.success
    assert _report(again)["dropped"] == []


def test_the_drop_waits_for_a_check_of_the_same_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = _warehouse(tmp_path, monkeypatch)
    with dg.instance_for_test() as instance:
        for run_id, name in (("other", "returns"), ("same", "orders")):
            config = {"ref": "dipper/draft", "name": name}
            _ = instance.add_run(
                dg.DagsterRun(
                    job_name=dbt_check.JOB_NAME,
                    run_id=run_id,
                    run_config={"ops": {"check_dbt_draft": {"config": config}}},
                    status=dg.DagsterRunStatus.STARTED,
                )
            )

        with pytest.raises(dg.Failure, match=r"dbt_check of orders .*run same"):
            _ = module.job.execute_in_process(
                run_config=_settings("orders"), instance=instance
            )

    assert set(SCRATCH[:3]) <= _schemas(warehouse)


@pytest.mark.parametrize("name", ["Orders", "orders; drop", ""])
def test_a_name_dbt_check_would_refuse_is_refused(name: str) -> None:
    with pytest.raises(dg.Failure, match="lowercase letters"):
        _ = module.job.execute_in_process(run_config=_settings(name))


def test_the_job_is_a_startable_check_that_never_retries() -> None:
    assert STARTABLE.items() <= module.job.tags.items()
    assert CHECK_LANE.items() <= module.job.tags.items()
    assert module.job.tags["dagster/max_retries"] == "0"
