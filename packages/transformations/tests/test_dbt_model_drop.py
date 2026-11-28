import shutil
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from analytics_client_config.run_tags import STARTABLE, WORK_LANE
from dulwich import porcelain

from analytics_transformations.defs import dbt_model_drop as module
from analytics_transformations.defs.dbt_docs import DBT_PROJECT
from tests.client_repository import AUTHOR, DBT, mounted_env

SAMPLE = DBT.parents[2] / "examples" / "sample-client" / "transform"
# A removed model's, seed's, or snapshot's relations, the sample client's live
# model, and a relation another namespace holds under the removed name.
REMOVED = [
    "local_intermediate.old_orders",
    "local_marts.old_orders",
    "local_seeds.old_orders",
    "local_snapshots.old_orders",
]
KEPT = ["local_marts.fct_orders__daily", "local_check_orders_marts.old_orders"]


def _client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The sample client's project in a repository, and a warehouse holding
    the relations of a model it no longer has beside ones it must keep."""
    repo = tmp_path / "client"
    _ = porcelain.init(str(repo))
    _ = shutil.copytree(SAMPLE, repo / "transform")
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"project", author=AUTHOR, sign=False)
    env = {**mounted_env(tmp_path, repo), "ANALYTICS_TOOLKIT_DBT": str(DBT)}
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    warehouse = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(warehouse)) as con:
        for relation in REMOVED + KEPT:
            schema = relation.partition(".")[0]
            _ = con.execute(f"create schema if not exists {schema}")
            _ = con.execute(f"create table {relation} as select 1 as id")
        _ = con.execute("drop table local_intermediate.old_orders")
        _ = con.execute("create view local_intermediate.old_orders as select 1 as id")
    return warehouse


def _relations(warehouse: Path) -> set[str]:
    with duckdb.connect(str(warehouse), read_only=True) as con:
        rows: list[tuple[object, ...]] = con.execute(
            "select table_schema, table_name from information_schema.tables"
        ).fetchall()
    return {f"{schema}.{name}" for schema, name in rows}


def _settings(model: str) -> dict[str, object]:
    return {"ops": {"drop_dbt_model": {"config": {"model": model}}}}


def _report(result: dg.ExecuteInProcessResult) -> dict[str, object]:
    [output] = [
        event.step_output_data.metadata
        for event in result.all_events
        if event.is_successful_output
    ]
    return {key: value.value for key, value in output.items()}


def test_a_removed_models_relations_are_dropped_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    warehouse = _client(tmp_path, monkeypatch)

    result = module.job.execute_in_process(run_config=_settings("old_orders"))
    again = module.job.execute_in_process(run_config=_settings("old_orders"))

    report = _report(result)
    assert set(report) == set(module.METADATA)
    assert report["model"] == "old_orders"
    assert report["dropped"] == REMOVED
    found = _relations(warehouse)
    assert not found & set(REMOVED)
    assert set(KEPT) <= found
    assert _report(again)["dropped"] == []


@pytest.mark.parametrize(
    ("model", "reason"),
    [
        ("fct_orders__daily", "latest commit still has fct_orders__daily"),
        ("stg_shopify_orders__orders", "toolkit's dbt package"),
        # Turned off for this client, but still the toolkit's.
        ("stg_fairing__questions", "toolkit's dbt package"),
    ],
)
def test_a_model_the_project_has_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, model: str, reason: str
) -> None:
    warehouse = _client(tmp_path, monkeypatch)

    with pytest.raises(dg.Failure, match=reason):
        _ = module.job.execute_in_process(run_config=_settings(model))

    assert set(KEPT + REMOVED) <= _relations(warehouse)


@pytest.mark.parametrize("model", ["Old_Orders", "old orders", "marts.old_orders"])
def test_a_name_that_is_no_model_name_is_refused(model: str) -> None:
    with pytest.raises(dg.Failure, match="not a model name"):
        _ = module.job.execute_in_process(run_config=_settings(model))


def test_a_node_aliased_as_the_model_owns_it() -> None:
    live = {"name": "orders_v2", "alias": "orders", "package_name": "client"}
    off = {"name": "stg_off", "alias": "stg_off", "package_name": "toolkit"}
    manifest = {
        "nodes": {"model.client.orders_v2": live},
        "disabled": {"model.toolkit.stg_off": [off]},
    }

    assert module.owner(manifest, "orders") == "client"
    assert module.owner(manifest, "orders_v2") == "client"
    assert module.owner(manifest, "stg_off") == "toolkit"
    assert module.owner(manifest, "old_orders") is None


def test_the_job_queues_with_builds_and_never_retries() -> None:
    assert STARTABLE.items() <= module.job.tags.items()
    assert WORK_LANE.items() <= module.job.tags.items()
    assert DBT_PROJECT.items() <= module.job.tags.items()
    assert module.job.tags["dagster/max_retries"] == "0"
