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
from tests.client_repository import AUTHOR, mounted_env, toolkit_repository
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

# A check builds every model and test the check client enables.
pytestmark = pytest.mark.dbt("fqn:*", "source:*")


def test_a_draft_builds_into_its_scratch_namespace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = toolkit_repository(tmp_path)
    porcelain.branch_create(str(repo), "dipper/draft/orders")
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    for key, value in mounted_env(tmp_path, repo).items():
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
    repo = toolkit_repository(tmp_path)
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
    env = {**mounted_env(tmp_path, repo), "ANALYTICS_CLIENT_CONFIG": str(config)}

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
    repo = toolkit_repository(tmp_path)
    with pytest.raises(ProjectError, match="client.yaml"):
        _ = module.check(
            mounted_env(tmp_path, repo), "HEAD", "upgrade", config_from_ref=True
        )


def test_a_draft_that_breaks_the_model_checks_fails_with_a_report(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    model = repo / "transform" / "models" / "marts" / "fct_draft.sql"
    model.parent.mkdir(parents=True, exist_ok=True)
    _ = model.write_text("select 1 as undeclared\n")
    porcelain.add(str(repo), paths=[str(model)])
    commit = porcelain.commit(str(repo), message=b"draft", author=AUTHOR, sign=False)

    with pytest.raises(dg.Failure) as failure:
        _ = module.check(mounted_env(tmp_path, repo), commit.decode(), "broken")

    assert failure.value.metadata["commit"] == dg.MetadataValue.text(commit.decode())
    assert failure.value.metadata["namespace"] == dg.MetadataValue.text(
        "local_check_broken"
    )


def test_a_draft_that_breaks_several_rules_lists_every_problem(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    model = repo / "transform" / "models" / "staging" / "stg_draft__rows.sql"
    model.parent.mkdir(parents=True, exist_ok=True)
    _ = model.write_text("select 1 as undeclared\n")
    porcelain.add(str(repo), paths=[str(model)])
    commit = porcelain.commit(str(repo), message=b"draft", author=AUTHOR, sign=False)

    with pytest.raises(dg.Failure) as failure:
        _ = module.check(mounted_env(tmp_path, repo), commit.decode(), "rules")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("rules")
    problems = failure.value.metadata["problems"]
    assert isinstance(problems, dg.JsonMetadataValue)
    found = [mapping(problem) for problem in sequence(problems.data)]
    draft = "model.analytics_toolkit.stg_draft__rows"
    rules = {text(problem["rule"]) for problem in found if problem["node"] == draft}
    # The owner, the description and the PII decisions are all named at once.
    assert {"model_declarations", "documentation", "pii"} <= rules
    assert str(failure.value).startswith(f"{len(found)} model checks failed: ")


def test_a_draft_dbt_cannot_parse_fails_with_dbts_error(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    model = repo / "transform" / "models" / "staging" / "stg_draft.sql"
    model.parent.mkdir(parents=True, exist_ok=True)
    _ = model.write_text("select * from {{ source('staging', 'stg_missing') }}\n")
    porcelain.add(str(repo), paths=[str(model)])
    commit = porcelain.commit(str(repo), message=b"draft", author=AUTHOR, sign=False)

    with pytest.raises(dg.Failure) as failure:
        _ = module.check(mounted_env(tmp_path, repo), commit.decode(), "unparsed")

    message = str(failure.value)
    assert failure.value.metadata["step"] == dg.MetadataValue.text("parse")
    assert message.startswith("dbt parse failed with exit code 2: ")
    assert "stg_draft" in message
    assert "source named 'staging.stg_missing' which was not found" in message
    assert "\x1b" not in message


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
