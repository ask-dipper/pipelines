"""Builds and checks that read the namespace's last successful build
(ADR 0078): a build after loads leaves unchanged views in place, and a check
builds only what its draft changes."""

import json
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
from tests.client_files import CHECK_CLIENT, write_client
from tests.client_repository import AUTHOR, DBT, mounted_env, toolkit_repository
from tests.model_build import rows
from tests.shopify_order_fixtures import (
    GOOD_LINES,
    GOOD_ORDERS,
    fill_raw,
    order_row,
    write_raw,
)

pytestmark = pytest.mark.dbt("fqn:*", "source:*")

# Two views no unit test tests; the first reads raw orders.
ORDERS = "stg_shopify_orders__order_attribution"
TAGS = "stg_shopify_orders__order_tags"
# A view a unit test tests, which every build re-creates.
TESTED = "stg_shopify_orders__orders"
STAGING = "local_staging"
MARKER = "left in place"
SAMPLE_CLIENT = Path(__file__).parents[3] / "examples/sample-client/transform"


def _env(tmp_path: Path, repo: Path) -> dict[str, str]:
    return {
        **mounted_env(tmp_path, repo),
        dbt_state.STATE_VARIABLE: str(tmp_path / "state"),
    }


def _mark(database: Path, *views: str) -> None:
    """Comment each view, so a view that is re-created loses the comment."""
    with duckdb.connect(str(database)) as con:
        for view in views:
            _ = con.execute(f"comment on view {STAGING}.{view} is '{MARKER}'")


def _marked(database: Path) -> set[str]:
    found = rows(
        database,
        "select view_name from duckdb_views() "
        f"where schema_name = '{STAGING}' and comment = '{MARKER}'",
    )
    return {str(name) for (name,) in found}


def _commit(repo: Path, rel: str, body: str, branch: str | None = None) -> str:
    path = repo / rel
    if branch is not None:
        porcelain.branch_create(str(repo), branch)
        porcelain.checkout(str(repo), branch)
    path.parent.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(body)
    porcelain.add(str(repo), paths=[str(path)])
    return porcelain.commit(
        str(repo), message=b"change", author=AUTHOR, sign=False
    ).decode()


def _add_order(database: Path) -> None:
    orders = [*GOOD_ORDERS, order_row("1005", "2026-07-03 12:00:00+00")]
    with duckdb.connect(str(database)) as con:
        fill_raw(con, orders, GOOD_LINES, [], [])


def test_a_build_after_loads_leaves_unchanged_views_in_place(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = _env(tmp_path, repo)

    first = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)
    _add_order(database)
    second = dbt_build.build(env)

    assert first.kept_views == 0
    assert second.kept_views > 0
    assert _marked(database) == {ORDERS, TAGS}
    # A view left in place reads the rows loaded since.
    with duckdb.connect(str(database), read_only=True) as con:
        found = con.execute(f"select count(*) from {STAGING}.{ORDERS}").fetchone()
    assert found == (len(GOOD_ORDERS) + 1,)


def test_a_build_after_a_model_change_re_creates_the_changed_view(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = _env(tmp_path, repo)
    _ = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)
    rel = f"transform/models/staging/shopify_orders/{ORDERS}.sql"
    _ = _commit(repo, rel, (repo / rel).read_text() + "\n-- changed\n")

    _ = dbt_build.build(env)

    assert _marked(database) == {TAGS}


def test_a_failed_build_keeps_no_build(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    env = _env(tmp_path, repo)
    _ = dbt_build.build(env)
    rel = f"transform/models/staging/shopify_orders/{ORDERS}.sql"
    _ = _commit(repo, rel, "select missing_column from nowhere\n")

    with pytest.raises(dg.Failure):
        _ = dbt_build.build(env)

    assert not (tmp_path / "state/local" / dbt_state.BUILD).exists()


def test_a_build_of_a_ref_re_creates_every_view(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    _ = _commit(repo, "client.yaml", CHECK_CLIENT.read_text())
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = _env(tmp_path, repo)
    _ = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)

    built = dbt_build.build(env, "HEAD")

    assert built.kept_views == 0
    assert _marked(database) == set()


def test_a_build_with_other_settings_re_creates_every_view(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = _env(tmp_path, repo)
    _ = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)
    zone = write_client(tmp_path / "config", "shopify_orders", zone="Europe/Paris")

    built = dbt_build.build({**env, **zone})

    assert built.kept_views == 0
    assert _marked(database) == set()


def test_a_build_without_a_state_folder_re_creates_every_view(
    tmp_path: Path,
) -> None:
    repo = toolkit_repository(tmp_path)
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = mounted_env(tmp_path, repo)
    _ = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)

    built = dbt_build.build(env)

    assert built.kept_views == 0
    assert _marked(database) == set()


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


def _sample(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    """The sample client with a second mart that reads the first, built once."""
    repo = tmp_path / "client"
    _ = shutil.copytree(SAMPLE_CLIENT, repo / "transform")
    yml = repo / "transform/models/marts/_marts__models.yml"
    head, unit_tests = yml.read_text().split("\nunit_tests:", 1)
    _ = yml.write_text(
        head.rstrip() + "\n" + WEEKLY_YAML + "\nunit_tests:" + unit_tests
    )
    _ = (repo / "transform/models/marts/fct_orders__total.sql").write_text(TOTAL)
    _ = porcelain.init(str(repo))
    porcelain.add(str(repo), paths=[str(repo / "transform")])
    _ = porcelain.commit(str(repo), message=b"project", author=AUTHOR, sign=False)
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    env = {
        **_env(tmp_path, repo),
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
    commit = _commit(repo, DAILY, body, branch="draft")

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
    commit = _commit(repo, DAILY, body, branch="draft")

    with pytest.raises(dg.Failure, match="not_null_fct_orders__total") as failure:
        _ = dbt_check.check(env, commit, "broken")

    assert failure.value.metadata["deferred_to"] == dg.MetadataValue.text("local")


def test_a_check_runs_a_changed_unit_test(tmp_path: Path) -> None:
    repo, env = _sample(tmp_path)
    yml = "transform/models/marts/_marts__models.yml"
    wrong = (repo / yml).read_text().replace("order_count: 2}", "order_count: 5}")
    commit = _commit(repo, yml, wrong, branch="draft")

    with pytest.raises(dg.Failure, match="fct_orders__daily_counts_non_test"):
        _ = dbt_check.check(env, commit, "unit")


def test_a_check_a_build_overlaps_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, env = _sample(tmp_path)
    body = (repo / DAILY).read_text() + "-- Reviewed.\n"
    commit = _commit(repo, DAILY, body, branch="draft")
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
    commit = _commit(repo, "transform/README.md", "Notes.\n", branch="draft")

    report = dbt_check.check(env, commit, "same")

    meta = report.metadata()
    assert meta["deferred_to"] == dg.MetadataValue.text("")
    assert "model.analytics_toolkit.stg_shopify_orders__orders" in _nodes(meta)


def _manifest(adapter: str, *views: str) -> dict[str, object]:
    nodes: dict[str, object] = {
        f"model.p.{view}": {
            "resource_type": "model",
            "package_name": dbt_state.TOOLKIT_PACKAGE,
            "fqn": ["p", view],
            "config": {"materialized": "view"},
        }
        for view in views
    }
    nodes["model.p.t"] = {
        "resource_type": "model",
        "fqn": ["p", "t"],
        "config": {"materialized": "table"},
    }
    return {"metadata": {"adapter_type": adapter}, "nodes": nodes}


TYPES = tuple(f"resource_type:{kind}" for kind in dbt_state.NODE_TYPES)


def test_unchanged_views_selects_all_but_the_views_the_kept_build_built() -> None:
    manifest = _manifest("duckdb", "a", "b", "c", "d")
    kept = dbt_state.KeptBuild(Path("state"), ("model.p.d",))
    present = Unloaded(
        models=("model.p.c",),
        views=("model.p.a", "model.p.c", "model.p.d"),
    )

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found == dbt_state.AfterLoads(
        Narrowing(
            select=(
                "state:modified+",
                *TYPES,
                "fqn:p.b",
                "fqn:p.c",
                "fqn:p.d",
                "fqn:p.t",
            ),
            state=Path("state"),
        ),
        ("model.p.a",),
    )


def test_unchanged_views_leaves_out_views_that_read_every_connection() -> None:
    manifest = _manifest("duckdb", "a", "b")
    nodes = mapping(manifest["nodes"])
    manifest["nodes"] = {
        **nodes,
        "model.p.b": {
            **mapping(nodes["model.p.b"]),
            "depends_on": {"macros": [dbt_state.UNION_CONNECTIONS]},
        },
    }
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a", "model.p.b"))

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)


@pytest.mark.parametrize("adapter", ["snowflake", "duckdb"])
def test_unchanged_views_selects_everything_with_no_view_to_leave(
    adapter: str,
) -> None:
    manifest = _manifest(adapter, "a")
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a",) if adapter == "snowflake" else ())

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found == dbt_state.AfterLoads(Narrowing())


def test_draft_changes_also_builds_staging_loaded_since_the_kept_build() -> None:
    manifest = _manifest("duckdb", "a", "b")
    kept = dbt_state.KeptBuild(Path("state"), ("model.p.a", "model.p.b"))

    skipped = Unloaded(models=("model.p.b",))

    found = dbt_state.draft_changes(manifest, kept, skipped, ["model.p.t"])

    assert found == Narrowing(
        select=("state:modified+", "fqn:p.a"), state=Path("state"), defer=True
    )


UNIT_TEST = "unit_test.p.t.counts"


def _unit_tested(manifest: dict[str, object], model: str) -> dict[str, object]:
    test = {"depends_on": {"nodes": [model]}}
    return {**manifest, "unit_tests": {UNIT_TEST: test}}


def test_draft_changes_builds_the_model_of_a_changed_unit_test() -> None:
    manifest = _unit_tested(_manifest("duckdb"), "model.p.t")
    kept = dbt_state.KeptBuild(Path("state"), ())

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), [UNIT_TEST])

    assert found.select == ("state:modified+", "fqn:p.t")


def test_unchanged_views_selects_a_clients_views() -> None:
    manifest = _manifest("duckdb", "a", "b")
    nodes = mapping(manifest["nodes"])
    manifest["nodes"] = {
        **nodes,
        "model.p.b": {**mapping(nodes["model.p.b"]), "package_name": "client"},
    }
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a", "model.p.b"))

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)


def test_a_seed_compared_by_its_path_alone_is_found() -> None:
    manifest = _manifest("duckdb")
    seed = {"resource_type": "seed", "checksum": {"name": "sha256"}}
    nodes = {**mapping(manifest["nodes"]), "seed.p.s": seed}

    assert dbt_state.seeds_compared({**manifest, "nodes": nodes})
    seed["checksum"] = {"name": "path"}
    assert not dbt_state.seeds_compared({**manifest, "nodes": nodes})


def test_a_project_with_a_default_selector_is_not_narrowed() -> None:
    manifest = _manifest("duckdb", "a")

    assert dbt_state.narrowable(manifest)
    assert not dbt_state.narrowable(
        {**manifest, "selectors": {"nightly": {"default": True}}}
    )


def test_draft_changes_builds_the_path_from_every_connection() -> None:
    manifest = _manifest("duckdb", "union", "between", "other")
    nodes = mapping(manifest["nodes"])
    union = {**mapping(nodes["model.p.union"])}
    union["depends_on"] = {"macros": [dbt_state.UNION_CONNECTIONS]}
    manifest["nodes"] = {**nodes, "model.p.union": union}
    manifest["parent_map"] = {
        "model.p.t": ["model.p.between", "model.p.other"],
        "model.p.between": ["model.p.union"],
        "model.p.union": ["source.p.raw.orders"],
        "model.p.other": [],
    }
    kept = dbt_state.KeptBuild(Path("state"), ())

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), ["model.p.t"])

    assert found.select == ("state:modified+", "fqn:p.between", "fqn:p.union")


def test_unchanged_views_selects_a_view_a_unit_test_tests() -> None:
    manifest = _unit_tested(_manifest("duckdb", "a", "b"), "model.p.b")
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a", "model.p.b"))

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)
    assert "fqn:p.b" in found.narrowing.select


def _kept(tmp_path: Path) -> tuple[dict[str, str], Where]:
    """A project and a fake build kept for the namespace ``local``."""
    env = {
        **mounted_env(tmp_path, tmp_path),
        dbt_state.STATE_VARIABLE: str(tmp_path / "state"),
    }
    project = tmp_path / "project"
    project.mkdir()
    _ = (project / "dbt_project.yml").write_text("vars: {cutoff: 1}\n")
    target = tmp_path / "target"
    target.mkdir()
    _ = (target / "manifest.json").write_text(
        json.dumps({"metadata": {"invocation_id": "first"}})
    )
    where = Where(project, "local", target)
    dbt_state.keep(env, where, Unloaded())
    return env, where


def test_a_kept_build_is_read_with_its_invocation(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)

    kept = dbt_state.last_build(env, where, "local")

    assert kept is not None
    assert kept.invocation == "first"
    assert dbt_state.still_kept(env, "local", kept)


def test_a_kept_build_being_replaced_is_not_read(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)
    _ = (tmp_path / "state/local/manifest.json").write_text(
        json.dumps({"metadata": {"invocation_id": "second"}})
    )

    assert dbt_state.last_build(env, where, "local") is None


def test_a_kept_build_is_not_read_after_a_change_of_project_vars(
    tmp_path: Path,
) -> None:
    env, where = _kept(tmp_path)
    _ = (where.project / "dbt_project.yml").write_text("vars: {cutoff: 2}\n")

    assert dbt_state.last_build(env, where, "local") is None


def test_a_kept_build_is_not_read_after_a_change_of_vars_yml(
    tmp_path: Path,
) -> None:
    env, where = _kept(tmp_path)
    _ = (where.project / "vars.yml").write_text("vars: {cutoff: 2}\n")

    assert dbt_state.last_build(env, where, "local") is None


def test_a_build_chosen_by_a_default_selector_is_not_kept(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)
    dbt_state.forget(env, "local")
    manifest = {
        "metadata": {"invocation_id": "second"},
        "selectors": {"nightly": {"default": True}},
    }
    _ = (where.target / "manifest.json").write_text(json.dumps(manifest))

    dbt_state.keep(env, where, Unloaded())

    assert dbt_state.last_build(env, where, "local") is None


def test_a_forgotten_build_is_no_longer_kept(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)
    kept = dbt_state.last_build(env, where, "local")
    assert kept is not None

    dbt_state.forget(env, "local")

    assert not dbt_state.still_kept(env, "local", kept)
    assert dbt_state.last_build(env, where, "local") is None
