"""What a build after loads and a check of a draft select from the
namespace's last successful build (ADR 0079), read from manifests alone."""

from pathlib import Path

import pytest

from analytics_transformations import dbt_after_loads, dbt_state
from analytics_transformations.dbt_runs import Narrowing, Unloaded
from analytics_transformations.manifest_values import mapping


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

    found = dbt_after_loads.unchanged_views(manifest, kept, present)

    assert found == dbt_after_loads.AfterLoads(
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

    found = dbt_after_loads.unchanged_views(manifest, kept, present)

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

    found = dbt_after_loads.unchanged_views(manifest, kept, present)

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

    found = dbt_after_loads.unchanged_views(manifest, kept, present)

    assert found == dbt_after_loads.AfterLoads(Narrowing())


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
        Path("state"), (), uncompared={"model.p.t": ["model.client.a"]}
    )

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), ["model.p.a"])

    assert found.select == ("state:modified+", FUNCTIONS, "fqn:p.t+")


def test_draft_changes_builds_from_a_node_whose_tags_changed() -> None:
    manifest = _manifest("duckdb")
    nodes = mapping(manifest["nodes"])
    manifest["nodes"] = {"model.p.t": {**mapping(nodes["model.p.t"]), "tags": ["b"]}}
    kept = dbt_state.KeptBuild(Path("state"), (), uncompared={"model.p.t": ["tag:a"]})

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), ["model.p.other"])

    assert "fqn:p.t+" in found.select


def test_a_project_whose_on_run_end_reads_results_is_not_narrowed() -> None:
    manifest = _manifest("duckdb")
    hook = {"resource_type": "operation", "name": "client-on-run-end-0"}
    nodes = {**mapping(manifest["nodes"]), "operation.client.end": hook}

    assert not dbt_state.narrowable({**manifest, "nodes": nodes})


def test_draft_changes_builds_the_path_from_every_connection_to_a_moved_node() -> None:
    manifest = _manifest("duckdb", "union", "a")
    nodes = mapping(manifest["nodes"])
    union = {"depends_on": {"macros": [dbt_state.UNION_CONNECTIONS]}}
    reads = {"depends_on": {"nodes": ["model.p.union", "model.p.a"]}}
    manifest["nodes"] = {
        **nodes,
        "model.p.union": {**mapping(nodes["model.p.union"]), **union},
        "model.p.t": {**mapping(nodes["model.p.t"]), **reads},
    }
    manifest["parent_map"] = {"model.p.t": ["model.p.union", "model.p.a"]}
    parents = {"model.p.t": ["model.p.union", "model.client.a"]}
    kept = dbt_state.KeptBuild(Path("state"), (), uncompared=parents)

    found = dbt_state.draft_changes(manifest, kept, Unloaded(), ["model.p.other"])

    assert "fqn:p.union" in found.select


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

    found = dbt_after_loads.unchanged_views(manifest, kept, present)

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

    found = dbt_after_loads.unchanged_views(manifest, kept, present)

    assert found.views == ("model.p.a",)
    assert "fqn:p.b" in found.narrowing.select
