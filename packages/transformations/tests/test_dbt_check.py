import os
import shutil
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from dulwich import porcelain

from analytics_transformations.client_project import ProjectError
from analytics_transformations.defs import dbt_check as module
from analytics_transformations.manifest_values import mapping, sequence, text
from tests.client_files import CHECK_CLIENT
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

# A check builds every model and test the check client enables.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")

DBT = Path(__file__).parents[1] / "dbt"
AUTHOR = b"Test <t@example.com>"


def _repository(tmp_path: Path) -> Path:
    """A client repository whose project, in transform/, is the toolkit's."""
    repo = tmp_path / "client"
    _ = porcelain.init(str(repo))
    _ = shutil.copytree(
        DBT, repo / "transform", ignore=shutil.ignore_patterns("target", "logs")
    )
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"project", author=AUTHOR, sign=False)
    return repo


def _env(tmp_path: Path, repo: Path) -> dict[str, str]:
    return {
        # A dbt build resets the process's time zone from the environment it
        # was given, and tests run in the zone conftest.py sets.
        "TZ": os.environ["TZ"],
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_CLIENT_CONFIG": str(CHECK_CLIENT),
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
        "DBT_PROJECT_DIR": str(tmp_path / "missing"),
        "DBT_PROFILES_DIR": str(DBT),
        "SHOPIFY_ORDERS_DATASET": "raw",
        "ANALYTICS_CLIENT_REPO": str(repo),
        "ANALYTICS_CLIENT_DBT_FOLDER": "transform",
    }


def test_a_draft_builds_into_its_scratch_namespace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = _repository(tmp_path)
    porcelain.branch_create(str(repo), "dipper/draft/orders")
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    for key, value in _env(tmp_path, repo).items():
        monkeypatch.setenv(key, value)

    result = module.job.execute_in_process(
        run_config={
            "ops": {
                "check_dbt_draft": {
                    "config": {"ref": "dipper/draft/orders", "name": "orders"}
                }
            }
        }
    )

    assert result.success
    [output] = [
        event
        for event in result.all_node_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    metadata = output.step_output_data.metadata
    assert metadata["namespace"] == dg.MetadataValue.text("local_check_orders")
    assert metadata["failed"] == dg.MetadataValue.int(0)
    nodes = metadata["nodes"]
    assert isinstance(nodes, dg.JsonMetadataValue)
    found_nodes = {
        (text(mapping(node)["node"]), text(mapping(node)["status"]))
        for node in sequence(nodes.data)
    }
    assert (
        "model.analytics_toolkit.stg_shopify_orders__orders",
        "success",
    ) in found_nodes
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        found = con.execute(
            "select count(*) from local_check_orders_staging.stg_shopify_orders__orders"
        ).fetchone()
        people = con.execute(
            "select count(*) from information_schema.schemata "
            "where schema_name = 'local_staging'"
        ).fetchone()
    assert found == (len(GOOD_ORDERS),)
    # The schemas people read are untouched.
    assert people == (0,)


def test_a_pinned_check_uses_committed_settings_and_reports_the_built_alias(
    tmp_path: Path,
) -> None:
    repo = _repository(tmp_path)
    config = repo / "client.yaml"
    _ = shutil.copyfile(CHECK_CLIENT, config)
    model = (
        repo / "transform/models/staging/shopify_orders/stg_shopify_orders__orders.sql"
    )
    _ = model.write_text(
        "{{ config(alias='orders_for_preview') }}\n" + model.read_text()
    )
    porcelain.add(str(repo), paths=[str(config), str(model)])
    commit = porcelain.commit(repo, message=b"enable orders", author=AUTHOR, sign=False)
    _ = config.write_text(config.read_text().replace("  shopify_orders:", "  {}"))
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    env = {**_env(tmp_path, repo), "ANALYTICS_CLIENT_CONFIG": str(config)}

    report = module.check(env, commit.decode(), "upgrade", config_from_ref=True)

    meta = report.metadata()
    assert meta["commit"] == dg.MetadataValue.text(commit.decode())
    assert meta["config_source"] == dg.MetadataValue.text("commit")
    relations = meta["relations"]
    assert isinstance(relations, dg.JsonMetadataValue)
    assert {
        "node": "model.analytics_toolkit.stg_shopify_orders__orders",
        "catalog": "warehouse",
        "schema": "local_check_upgrade_staging",
        "identifier": "orders_for_preview",
    } in sequence(relations.data)
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        assert con.execute(
            "select count(*) from local_check_upgrade_staging.orders_for_preview"
        ).fetchone() == (len(GOOD_ORDERS),)


def test_a_pinned_check_does_not_fall_back_when_the_commit_lacks_client_yaml(
    tmp_path: Path,
) -> None:
    repo = _repository(tmp_path)
    with pytest.raises(ProjectError, match="client.yaml"):
        _ = module.check(_env(tmp_path, repo), "HEAD", "upgrade", config_from_ref=True)


def test_a_draft_that_breaks_the_model_checks_fails_with_a_report(
    tmp_path: Path,
) -> None:
    repo = _repository(tmp_path)
    model = repo / "transform" / "models" / "marts" / "fct_draft.sql"
    model.parent.mkdir(parents=True, exist_ok=True)
    _ = model.write_text("select 1 as undeclared\n")
    porcelain.add(str(repo), paths=[str(model)])
    commit = porcelain.commit(str(repo), message=b"draft", author=AUTHOR, sign=False)

    with pytest.raises(dg.Failure) as failure:
        _ = module.check(_env(tmp_path, repo), commit.decode(), "broken")

    assert failure.value.metadata["commit"] == dg.MetadataValue.text(commit.decode())
    assert failure.value.metadata["namespace"] == dg.MetadataValue.text(
        "local_check_broken"
    )


@pytest.mark.parametrize("name", ["Orders", "1orders", "orders-draft", "a" * 41, ""])
def test_a_bad_name_is_refused(name: str) -> None:
    with pytest.raises(ValueError, match="lowercase letters"):
        _ = module.scratch_namespace({"ANALYTICS_ENVIRONMENT": "local"}, name)


def test_a_staging_name_gets_a_namespace_dbt_accepts() -> None:
    # generate_schema_name refuses a namespace with two underscores in a row,
    # which every stg_<source>__<entity> name has.
    namespace = module.scratch_namespace(
        {"ANALYTICS_ENVIRONMENT": "local"}, "stg_petstore__pets"
    )

    assert namespace == "local_check_stg_petstore_pets"


def test_dbt_check_may_be_started_by_hand_and_never_retries() -> None:
    assert module.job.tags.get("analytics/startable") == "true"
    assert module.job.tags.get("dagster/max_retries") == "0"
