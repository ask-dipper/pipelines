"""Builds that read the namespace's last successful build (ADR 0079): a build
after loads leaves unchanged views in place. Also what a build keeps, and what
a build and a check select from it."""

import json
from pathlib import Path

import dagster as dg
import duckdb
import pytest

from analytics_transformations import dbt_state
from analytics_transformations.dbt_runs import (
    PARSED_MANIFEST,
    Narrowing,
    Unloaded,
    Where,
)
from analytics_transformations.defs import dbt_build
from analytics_transformations.manifest_values import mapping, read_json
from tests.client_files import CHECK_CLIENT, write_client
from tests.client_repository import (
    commit_file,
    kept_env,
    mounted_env,
    toolkit_repository,
)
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
    env = kept_env(tmp_path, repo)

    first = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)
    _add_order(database)
    second = dbt_build.build(env)

    assert first.kept_views == 0
    assert second.kept_views > 0
    # The kept manifest holds no SQL a build compiled.
    kept = read_json(tmp_path / "state/local" / dbt_state.MANIFEST)
    sections = ("nodes", "unit_tests", "functions")
    nodes = [node for key in sections for node in mapping(mapping(kept)[key]).values()]
    assert nodes
    assert not [node for node in nodes if "compiled_code" in mapping(node)]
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
    env = kept_env(tmp_path, repo)
    _ = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)
    rel = f"transform/models/staging/shopify_orders/{ORDERS}.sql"
    _ = commit_file(repo, rel, (repo / rel).read_text() + "\n-- changed\n")

    _ = dbt_build.build(env)

    assert _marked(database) == {TAGS}


def test_a_build_parses_with_build_flags(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    body = (
        "{{ config(schema='marts', "
        "alias='built' if flags.WHICH == 'build' else 'parsed') }}\n"
        "select 1 as id\n"
    )
    _ = commit_file(repo, "transform/models/which.sql", body)

    _ = dbt_build.build(kept_env(tmp_path, repo))

    found = rows(
        database,
        "select table_name from information_schema.tables "
        "where table_name in ('built', 'parsed')",
    )
    assert found == [("built",)]


def test_a_failed_build_keeps_no_build(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    write_raw(tmp_path / "warehouse.duckdb", GOOD_ORDERS, GOOD_LINES)
    env = kept_env(tmp_path, repo)
    _ = dbt_build.build(env)
    rel = f"transform/models/staging/shopify_orders/{ORDERS}.sql"
    _ = commit_file(repo, rel, "select missing_column from nowhere\n")

    with pytest.raises(dg.Failure):
        _ = dbt_build.build(env)

    assert not (tmp_path / "state/local" / dbt_state.BUILD).exists()


def test_a_build_of_a_ref_re_creates_every_view(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    _ = commit_file(repo, "client.yaml", CHECK_CLIENT.read_text())
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = kept_env(tmp_path, repo)
    _ = dbt_build.build(env)
    _mark(database, ORDERS, TAGS, TESTED)

    built = dbt_build.build(env, "HEAD")

    assert built.kept_views == 0
    assert _marked(database) == set()


def test_a_build_with_other_settings_re_creates_every_view(tmp_path: Path) -> None:
    repo = toolkit_repository(tmp_path)
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    env = kept_env(tmp_path, repo)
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


WRAPPER = "macro.p.all_shops"


@pytest.mark.parametrize("macro", [dbt_state.UNION_CONNECTIONS, WRAPPER])
def test_unchanged_views_leaves_out_views_that_read_every_connection(
    macro: str,
) -> None:
    manifest = _manifest("duckdb", "a", "b")
    nodes = mapping(manifest["nodes"])
    manifest["nodes"] = {
        **nodes,
        "model.p.b": {
            **mapping(nodes["model.p.b"]),
            "depends_on": {"macros": [macro]},
        },
    }
    # A macro of the client's that unions the connections for its models.
    wraps = {"depends_on": {"macros": [dbt_state.UNION_CONNECTIONS]}}
    manifest["macros"] = {WRAPPER: wraps}
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a", "model.p.b"))

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)


def test_unchanged_views_leaves_out_views_with_a_clients_hook() -> None:
    manifest = _manifest("duckdb", "a", "b")
    nodes = mapping(manifest["nodes"])
    ours = {"sql": f"{dbt_state.TOOLKIT_HOOK} comment on view"}
    theirs = {"sql": "insert into audit.refreshes select now()"}

    def hooked(view: str, *hooks: object) -> dict[str, object]:
        node = mapping(nodes[f"model.p.{view}"])
        return {**node, "config": {**mapping(node["config"]), "post-hook": list(hooks)}}

    manifest["nodes"] = {
        **nodes,
        "model.p.a": hooked("a", ours),
        "model.p.b": hooked("b", ours, theirs),
    }
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a", "model.p.b"))

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)
    assert "--no-defer" in found.narrowing.options()


def test_a_changed_macro_is_found() -> None:
    macros = {"macro.p.cents": {"macro_sql": "{{ x }} * 100"}}
    kept = dbt_state.KeptBuild(
        Path("state"),
        (),
        macros={"macro.p.cents": macros["macro.p.cents"]["macro_sql"]},
    )

    changed = {"macro.p.cents": {"macro_sql": "{{ x }} * 1000"}}

    assert dbt_state.same_macros({"macros": macros}, kept)
    assert not dbt_state.same_macros({"macros": changed}, kept)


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
        select=("state:modified+", FUNCTIONS, "fqn:p.a"),
        state=Path("state"),
        defer=True,
    )
    options = found.options()
    assert "--defer-state" in options
    assert options[options.index("--indirect-selection") + 1] == "eager"


UNIT_TEST = "unit_test.p.t.counts"
FUNCTIONS = "resource_type:function"


def test_draft_changes_builds_from_a_node_that_reads_another_node() -> None:
    manifest = _manifest("duckdb", "a")
    nodes = mapping(manifest["nodes"])
    reads = {"depends_on": {"nodes": ["model.p.a"]}}
    manifest["nodes"] = {**nodes, "model.p.t": {**mapping(nodes["model.p.t"]), **reads}}
    # The kept build read the client's model of that name, since removed.
    kept = dbt_state.KeptBuild(
        Path("state"), (), parents={"model.p.t": ["model.client.a"]}
    )

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), ["model.p.a"])

    assert found.select == ("state:modified+", FUNCTIONS, "fqn:p.t+")


def _unit_tested(manifest: dict[str, object], model: str) -> dict[str, object]:
    test = {"depends_on": {"nodes": [model]}}
    return {**manifest, "unit_tests": {UNIT_TEST: test}}


def test_draft_changes_builds_the_model_of_a_changed_unit_test() -> None:
    manifest = _unit_tested(_manifest("duckdb"), "model.p.t")
    kept = dbt_state.KeptBuild(Path("state"), ())

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), [UNIT_TEST])

    assert found.select == ("state:modified+", FUNCTIONS, "fqn:p.t")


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


def test_a_project_with_a_versioned_contract_is_not_narrowed() -> None:
    manifest = _manifest("duckdb")
    node = mapping(mapping(manifest["nodes"])["model.p.t"])
    contract = {**mapping(node["config"]), "contract": {"enforced": True}}

    unversioned = {"model.p.t": {**node, "config": contract}}
    versioned = {"model.p.t": {**node, "config": contract, "version": 2}}

    assert dbt_state.narrowable({**manifest, "nodes": unversioned})
    assert not dbt_state.narrowable({**manifest, "nodes": versioned})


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

    assert found.select == (
        "state:modified+",
        FUNCTIONS,
        "fqn:p.between",
        "fqn:p.union",
    )


def test_unchanged_views_selects_a_view_a_unit_test_tests() -> None:
    manifest = _unit_tested(_manifest("duckdb", "a", "b"), "model.p.b")
    kept = dbt_state.KeptBuild(Path("state"), ())
    present = Unloaded(views=("model.p.a", "model.p.b"))

    found = dbt_state.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)
    assert "fqn:p.b" in found.narrowing.select


def _parsed(invocation: str, **nodes: object) -> dict[str, object]:
    return {
        "metadata": {"invocation_id": invocation},
        "nodes": nodes,
        "functions": {},
    }


def _kept(tmp_path: Path) -> tuple[dict[str, str], Where]:
    """A project and a fake build kept for the namespace ``local``."""
    env = kept_env(tmp_path, tmp_path)
    project = tmp_path / "project"
    project.mkdir()
    _ = (project / "dbt_project.yml").write_text("vars: {cutoff: 1}\n")
    target = tmp_path / "target"
    target.mkdir()
    _ = (target / PARSED_MANIFEST).write_text(json.dumps(_parsed("first")))
    where = Where(project, "local", target)
    dbt_state.keep(env, where, Unloaded(), ())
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


def test_a_build_chosen_by_a_default_selector_is_not_kept(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)
    dbt_state.forget(env, "local")
    manifest = {
        **_parsed("second"),
        "selectors": {"nightly": {"default": True}},
    }
    _ = (where.target / PARSED_MANIFEST).write_text(json.dumps(manifest))

    dbt_state.keep(env, where, Unloaded(), ())

    assert dbt_state.last_build(env, where, "local") is None


def test_a_kept_build_without_its_manifest_is_not_read(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)

    (tmp_path / "state/local" / dbt_state.MANIFEST).unlink()

    assert dbt_state.last_build(env, where, "local") is None


def test_a_build_that_left_a_relation_out_is_not_kept(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)
    dbt_state.forget(env, "local")
    table = {"resource_type": "model", "config": {"materialized": "table"}}
    ephemeral = {"resource_type": "model", "config": {"materialized": "ephemeral"}}
    manifest = _parsed("second", **{"model.p.t": table, "model.p.e": ephemeral})
    _ = (where.target / PARSED_MANIFEST).write_text(json.dumps(manifest))

    dbt_state.keep(env, where, Unloaded(), ())
    assert dbt_state.last_build(env, where, "local") is None

    dbt_state.keep(env, where, Unloaded(), ["model.p.t"])
    assert dbt_state.last_build(env, where, "local") is not None


def test_a_forgotten_build_is_no_longer_kept(tmp_path: Path) -> None:
    env, where = _kept(tmp_path)
    kept = dbt_state.last_build(env, where, "local")
    assert kept is not None

    dbt_state.forget(env, "local")

    assert not dbt_state.still_kept(env, "local", kept)
    assert dbt_state.last_build(env, where, "local") is None
