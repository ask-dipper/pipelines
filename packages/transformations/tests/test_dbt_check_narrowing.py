"""Checks that read the environment namespace's last successful build (ADR
0078): a check builds only what its draft changes and reads the rest from that
build."""

import shutil
from collections.abc import Mapping
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from dulwich import porcelain

from analytics_transformations import dbt_state
from analytics_transformations.dbt_runs import EVERYTHING, Narrowing, Unloaded, Where
from analytics_transformations.defs import dbt_build, dbt_check
from analytics_transformations.manifest_values import mapping, sequence, text
from tests.client_files import write_client
from tests.client_repository import (
    AUTHOR,
    DBT,
    commit_file,
    kept_env,
    toolkit_repository,
)
from tests.model_build import rows
from tests.shopify_order_fixtures import GOOD_LINES, GOOD_ORDERS, write_raw

pytestmark = pytest.mark.dbt("fqn:*", "source:*")

SAMPLE_CLIENT = Path(__file__).parents[3] / "examples/sample-client/transform"


WEEKLY_YAML = """
  - name: fct_orders__total
    description: Non-test Shopify orders in all.
    config:
      contract: {enforced: false}
      meta:
        grain: One row
        key: [order_count]
    columns:
      - name: order_count
        data_type: bigint
        description: Non-test Shopify orders.
        config: {meta: {pii: false}}
        data_tests: [not_null, unique]
"""
TOTAL = "select sum(order_count) as order_count from {{ ref('fct_orders__daily') }}\n"
DAILY = "transform/models/marts/fct_orders__daily.sql"
TOTAL_PATH = "transform/models/marts/fct_orders__total.sql"
EVENTS = "model.analytics_toolkit.stg_klaviyo__events"


def _sample(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    """The sample client with a second mart that reads the first, built once."""
    repo = tmp_path / "client"
    _ = shutil.copytree(SAMPLE_CLIENT, repo / "transform")
    yml = repo / "transform/models/marts/_marts__models.yml"
    head, unit_tests = yml.read_text().split("\nunit_tests:", 1)
    _ = yml.write_text(
        head.rstrip() + "\n" + WEEKLY_YAML + "\nunit_tests:" + unit_tests
    )
    _ = (repo / TOTAL_PATH).write_text(TOTAL)
    _ = porcelain.init(str(repo))
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"project", author=AUTHOR, sign=False)
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    env = {
        **kept_env(tmp_path, repo),
        **write_client(tmp_path / "config", "shopify_orders"),
        "ANALYTICS_TOOLKIT_DBT": str(DBT),
    }
    _ = dbt_build.build(env)
    return repo, env


def _nodes(metadata: Mapping[str, object]) -> set[str]:
    nodes = metadata["nodes"]
    assert isinstance(nodes, dg.JsonMetadataValue)
    return {text(mapping(node)["node"]) for node in sequence(nodes.data)}


def _schemas(database: Path) -> set[str]:
    found = rows(database, "select schema_name from duckdb_schemas()")
    return {str(name) for (name,) in found}


def test_a_check_builds_only_what_the_draft_changes(tmp_path: Path) -> None:
    repo, env = _sample(tmp_path)
    body = (repo / DAILY).read_text() + "-- Reviewed.\n"
    commit = commit_file(repo, DAILY, body, branch="draft")

    report = dbt_check.check(env, commit, "daily")

    meta = report.metadata()
    built = _nodes(meta)
    assert "model.sample_client.fct_orders__daily" in built
    assert "model.sample_client.fct_orders__total" in built
    assert (
        "unit_test.sample_client.fct_orders__daily.fct_orders__daily_counts_non_test_orders_per_day"
        in built
    )
    assert not any(node.startswith("model.analytics_toolkit.") for node in built)
    assert meta["deferred_to"] == dg.MetadataValue.text("local")
    assert "local_check_daily_staging" not in _schemas(tmp_path / "warehouse.duckdb")
    with duckdb.connect(str(tmp_path / "warehouse.duckdb"), read_only=True) as con:
        total = con.execute(
            "select order_count from local_check_daily_marts.fct_orders__total"
        ).fetchone()
    assert total == (3,)


def test_a_check_finds_what_a_draft_breaks_downstream(tmp_path: Path) -> None:
    repo, env = _sample(tmp_path)
    # The unit test's days stay; every loaded order, in July, goes.
    where = "where not is_test and order_date < '2026-06-01'"
    body = (repo / DAILY).read_text().replace("where not is_test", where)
    commit = commit_file(repo, DAILY, body, branch="draft")

    with pytest.raises(dg.Failure, match="not_null_fct_orders__total") as failure:
        _ = dbt_check.check(env, commit, "broken")

    assert failure.value.metadata["deferred_to"] == dg.MetadataValue.text("local")


def test_a_check_runs_a_changed_unit_test(tmp_path: Path) -> None:
    repo, env = _sample(tmp_path)
    yml = "transform/models/marts/_marts__models.yml"
    wrong = (repo / yml).read_text().replace("order_count: 2}", "order_count: 5}")
    commit = commit_file(repo, yml, wrong, branch="draft")

    with pytest.raises(dg.Failure, match="fct_orders__daily_counts_non_test"):
        _ = dbt_check.check(env, commit, "unit")


def test_a_check_a_build_overlaps_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, env = _sample(tmp_path)
    body = (repo / DAILY).read_text() + "-- Reviewed.\n"
    commit = commit_file(repo, DAILY, body, branch="draft")
    build = dbt_check.dbt_build

    def overlapped(
        env: Mapping[str, str],
        where: Where,
        skip: Unloaded,
        narrowing: Narrowing = EVERYTHING,
    ) -> None:
        # A build of the environment's namespace starts meanwhile.
        dbt_state.forget(env, "local")
        build(env, where, skip, narrowing)

    monkeypatch.setattr(dbt_check, "dbt_build", overlapped)

    with pytest.raises(dg.Failure, match="ran while the check read") as failure:
        _ = dbt_check.check(env, commit, "overlap")

    assert failure.value.metadata["deferred_to"] == dg.MetadataValue.text("local")


def test_a_check_that_changes_nothing_dbt_builds_builds_everything(
    tmp_path: Path,
) -> None:
    repo, env = _sample(tmp_path)
    commit = commit_file(repo, "transform/README.md", "Notes.\n", branch="draft")

    report = dbt_check.check(env, commit, "same")

    meta = report.metadata()
    assert meta["deferred_to"] == dg.MetadataValue.text("")
    assert "model.analytics_toolkit.stg_shopify_orders__orders" in _nodes(meta)


def test_a_check_leaves_nothing_of_an_earlier_check_of_its_name(
    tmp_path: Path,
) -> None:
    repo, env = _sample(tmp_path)
    daily = (repo / DAILY).read_text()
    _ = commit_file(repo, DAILY, daily + "-- Reviewed.\n", branch="draft")
    _ = dbt_check.check(env, "draft", "again")
    _ = commit_file(repo, DAILY, daily)
    commit = commit_file(repo, TOTAL_PATH, TOTAL + "-- Reviewed.\n")

    report = dbt_check.check(env, commit, "again")

    assert report.metadata()["deferred_to"] == dg.MetadataValue.text("local")
    found = rows(
        tmp_path / "warehouse.duckdb",
        "select table_name from information_schema.tables "
        "where table_schema = 'local_check_again_marts'",
    )
    assert {str(name) for (name,) in found} == {"fct_orders__total"}


def test_a_draft_that_changes_only_unloaded_staging_checks_everything(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    # Klaviyo is turned on but has never loaded.
    env = {
        **kept_env(tmp_path, repo),
        **write_client(tmp_path / "config", "shopify_orders", "klaviyo"),
    }
    built = dbt_build.build(env)
    assert EVENTS in built.skipped.models
    rel = "transform/models/staging/klaviyo/stg_klaviyo__events.sql"
    body = (repo / rel).read_text() + "\n-- Reviewed.\n"
    commit = commit_file(repo, rel, body, branch="draft")

    report = dbt_check.check(env, commit, "unloaded")

    meta = report.metadata()
    assert meta["deferred_to"] == dg.MetadataValue.text("")
    assert "model.analytics_toolkit.stg_shopify_orders__orders" in _nodes(meta)
