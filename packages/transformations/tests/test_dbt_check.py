import logging
import shutil
from collections.abc import Mapping
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from dulwich import porcelain

from analytics_transformations.client_project import ProjectError
from analytics_transformations.defs import dbt_check as module
from analytics_transformations.manifest_values import mapping, sequence, text
from tests.client_files import CHECK_CLIENT, write_client
from tests.client_repository import AUTHOR, DBT, mounted_env, toolkit_repository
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


def _write_loaded(database: Path) -> None:
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    with duckdb.connect(str(database)) as con:
        _ = con.execute(
            "create table raw_shopify_orders.order_ids (shop_id text, order_id text)"
        )


def _check_two_sources(tmp_path: Path, repo: Path) -> dict[str, str]:
    _write_loaded(tmp_path / "warehouse.duckdb")
    return {
        **mounted_env(tmp_path, repo),
        **write_client(tmp_path / "config", "shopify_orders", "klaviyo"),
    }


def _warnings(instance: dg.DagsterInstance, run_id: str) -> list[str]:
    return [
        entry.user_message
        for entry in instance.all_logs(run_id)
        if entry.level == logging.WARNING and "have not loaded" in entry.user_message
    ]


def test_check_skips_unloaded_toolkit_staging_and_reports_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = toolkit_repository(tmp_path)
    porcelain.branch_create(str(repo), "dipper/draft/unloaded")
    for key, value in _check_two_sources(tmp_path, repo).items():
        monkeypatch.setenv(key, value)

    with dg.instance_for_test() as instance:
        result = module.job.execute_in_process(
            run_config={
                "ops": {
                    "check_dbt_draft": {
                        "config": {"ref": "dipper/draft/unloaded", "name": "unloaded"}
                    }
                }
            },
            instance=instance,
        )
        logged = _warnings(instance, result.run_id)

    assert result.success
    [output] = [
        event
        for event in result.all_node_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    meta = output.step_output_data.metadata
    tables = meta["skipped_raw_tables"]
    models = meta["skipped_models"]
    assert isinstance(tables, dg.JsonMetadataValue)
    assert isinstance(models, dg.JsonMetadataValue)
    assert tables.data
    assert all("klaviyo" in table for table in tables.data)
    assert "model.analytics_toolkit.stg_klaviyo__events" in (models.data or [])
    assert len(logged) == 1
    assert "source:klaviyo" in logged[0]


SAMPLE_CLIENT = Path(__file__).parents[3] / "examples/sample-client/transform"


def _sample_repository(tmp_path: Path, files: Mapping[str, str]) -> tuple[Path, str]:
    repo = tmp_path / "client"
    _ = shutil.copytree(SAMPLE_CLIENT, repo / "transform")
    _ = porcelain.init(str(repo))
    for rel, body in files.items():
        path = repo / rel
        if not body and path.exists():
            path.unlink()
            continue
        path.parent.mkdir(parents=True, exist_ok=True)
        _ = path.write_text(body)
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    commit = porcelain.commit(
        str(repo), message=b"draft", author=AUTHOR, sign=False
    ).decode()
    return repo, commit


def test_check_fails_when_client_model_depends_on_skipped_staging(
    tmp_path: Path,
) -> None:
    repo, commit = _sample_repository(
        tmp_path,
        {
            "transform/models/marts/fct_orders__daily.sql": "",
            "transform/models/marts/_marts__models.yml": (
                "version: 2\nmodels:\n  - name: fct_events\n"
                "    description: Client events.\n"
                "    config:\n      contract: {enforced: false}\n"
                "      meta:\n        grain: One row.\n        key: [event_name]\n"
                "    columns:\n      - name: event_name\n        data_type: text\n"
                "        description: Event name.\n"
                "        config: {meta: {pii: false}}\n"
                "        data_tests: [not_null, unique]\n"
            ),
            "transform/models/marts/fct_events.sql": (
                "select event_name "
                "from {{ ref('analytics_toolkit', 'stg_klaviyo__events') }}\n"
            ),
        },
    )
    env = {**_check_two_sources(tmp_path, repo), "ANALYTICS_TOOLKIT_DBT": str(DBT)}

    with pytest.raises(dg.Failure, match="model.sample_client.fct_events") as failure:
        _ = module.check(env, commit, "skipped_dep")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")
    tables = failure.value.metadata["skipped_raw_tables"]
    models = failure.value.metadata["skipped_models"]
    assert isinstance(tables, dg.JsonMetadataValue)
    assert isinstance(models, dg.JsonMetadataValue)
    assert all("klaviyo" in table for table in (tables.data or []))
    assert "model.analytics_toolkit.stg_klaviyo__events" in (models.data or [])


def test_check_fails_when_client_model_reads_missing_client_source(
    tmp_path: Path,
) -> None:
    repo, commit = _sample_repository(
        tmp_path,
        {
            "transform/models/staging/custom/_custom__sources.yml": (
                "version: 2\nsources:\n- name: custom\n"
                "  description: Custom client source.\n  schema: raw_custom\n"
                "  tables:\n  - name: events\n    description: Custom events.\n"
                "    columns:\n    - name: id\n      description: Event ID.\n"
                "      config: {meta: {pii: false}}\n"
            ),
            "transform/models/staging/custom/stg_custom__events.sql": (
                "{{ config(schema='staging', materialized='view') }}\n"
                "select id from {{ source('custom', 'events') }}\n"
            ),
            "transform/models/staging/custom/_custom__models.yml": (
                "version: 2\nmodels:\n- name: stg_custom__events\n"
                "  description: Custom events.\n  config:\n    meta:\n"
                "      owner: platform\n      schema_description: >\n"
                "        Internal views, one per source entity: renamed, cast and\n"
                "        lightly normalized raw data. Not a consumer interface.\n"
                "      grain: One row per event.\n"
                "      key: [id]\n  columns:\n  - name: id\n"
                "    description: Event ID.\n    config: {meta: {pii: false}}\n"
                "    data_tests: [not_null, unique]\n"
            ),
        },
    )
    _write_loaded(tmp_path / "warehouse.duckdb")
    env = {**mounted_env(tmp_path, repo), "ANALYTICS_TOOLKIT_DBT": str(DBT)}

    with pytest.raises(
        dg.Failure, match="model.sample_client.stg_custom__events"
    ) as failure:
        _ = module.check(env, commit, "client_src")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")


def test_check_fails_when_skips_leave_zero_nodes_to_build(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")):
        pass

    with pytest.raises(dg.Failure, match="ran no models or tests") as failure:
        _ = module.check(mounted_env(tmp_path, repo), "HEAD", "empty")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")
    assert failure.value.metadata["nodes"] == dg.MetadataValue.json([])
    tables = failure.value.metadata["skipped_raw_tables"]
    models = failure.value.metadata["skipped_models"]
    assert isinstance(tables, dg.JsonMetadataValue) and tables.data
    assert isinstance(models, dg.JsonMetadataValue) and models.data


@pytest.mark.usefixtures("schema_renames")
def test_check_fails_fast_on_unmigrated_legacy_schema(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    _write_loaded(tmp_path / "warehouse.duckdb")
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as con:
        _ = con.execute("create schema shopify_orders_raw")

    with pytest.raises(dg.Failure, match="raw_upgrade") as failure:
        _ = module.check(mounted_env(tmp_path, repo), "HEAD", "legacy")

    assert failure.value.metadata["step"] == dg.MetadataValue.text("build")
