"""The tables a build after loads leaves in place (ADR 0086), read from
manifests alone."""

from pathlib import Path

import pytest

from analytics_transformations import dbt_after_loads, dbt_state
from analytics_transformations.dbt_runs import Narrowing, Unloaded
from analytics_transformations.manifest_values import mapping, sequence

TYPES = ("resource_type:seed", "resource_type:snapshot", "resource_type:function")
WRAPPER = "macro.p.all_shops"
UNIT_TEST = "unit_test.p.t.counts"

# Tables a build after loads may leave in place (ADR 0086): two raw datasets,
# a view on each, and tables that read one, the other, both, and another table.
ORDERS, ADS = "source.p.orders.o", "source.p.ads.a"
LOADS = {ORDERS: "raw_orders=5:2", ADS: "raw_ads=7:1"}
READS = {
    "stg_o": [ORDERS],
    "stg_a": [ADS],
    "fct_o": ["model.p.stg_o"],
    "fct_a": ["model.p.stg_a"],
    "fct_both": ["model.p.fct_o", "model.p.stg_a"],
    "fct_top": ["model.p.fct_o"],
}
TABLES = tuple(sorted(f"model.p.{name}" for name in READS if name.startswith("fct")))


def _tables(adapter: str = "duckdb", **changes: dict[str, object]) -> dict[str, object]:
    """The manifest of ``READS``; ``changes`` are merged into the named nodes."""
    nodes: dict[str, object] = {}
    children: dict[str, list[str]] = {}
    for name, parents in READS.items():
        kind = "table" if name.startswith("fct") else "view"
        nodes[f"model.p.{name}"] = {
            "resource_type": "model",
            "package_name": dbt_state.TOOLKIT_PACKAGE,
            "fqn": ["p", name],
            "config": {"materialized": kind},
            "depends_on": {"nodes": parents, "macros": []},
            **changes.get(name, {}),
        }
        for parent in parents:
            children.setdefault(parent, []).append(f"model.p.{name}")
    return {
        "metadata": {"adapter_type": adapter},
        "nodes": nodes,
        "sources": {ORDERS: {}, ADS: {}},
        "child_map": children,
    }


def _left(
    manifest: object,
    loads: dict[str, str] | None = None,
    present: tuple[str, ...] = TABLES,
    kept: dbt_state.KeptBuild | None = None,
) -> tuple[str, ...]:
    """The tables left in place when the raw datasets now hold ``loads``."""
    before = kept or dbt_state.KeptBuild(Path("state"), (), loads=LOADS)
    now = Unloaded(present_tables=present, loads=LOADS if loads is None else loads)
    return dbt_after_loads.unchanged(manifest, before, now).tables


def test_tables_whose_raw_datasets_have_no_new_load_are_left_in_place() -> None:
    found = dbt_after_loads.unchanged(
        _tables(),
        dbt_state.KeptBuild(Path("state"), (), loads=LOADS),
        Unloaded(present_tables=TABLES, loads=LOADS),
    )

    assert found.tables == TABLES
    # No view is in the warehouse, so every view is selected; no table is.
    assert found.narrowing == Narrowing(
        select=(
            "state:modified+",
            *TYPES,
            "fqn:p.stg_a",
            "fqn:p.stg_o",
        ),
        state=Path("state"),
    )


def test_a_new_load_selects_every_table_downstream_of_its_dataset() -> None:
    assert _left(_tables(), {**LOADS, ORDERS: "raw_orders=6:3"}) == ("model.p.fct_a",)
    assert _left(_tables(), {**LOADS, ADS: "raw_ads=8:2"}) == (
        "model.p.fct_o",
        "model.p.fct_top",
    )


def test_checks_follow_any_changed_or_unknown_input() -> None:
    manifest = _tables()
    inputs = {
        "direct": [ORDERS],
        "orders": ["model.p.stg_o"],
        "both": ["model.p.stg_a", "model.p.stg_o"],
        "ads": ["model.p.stg_a"],
        "dynamic": ["model.p.stg_a"],
        "indirect": ["model.p.stg_a"],
        "untracked": [],
    }
    nodes = mapping(manifest["nodes"])
    children = mapping(manifest["child_map"])
    for name, parents in inputs.items():
        test = f"test.p.{name}"
        nodes[test] = {
            "resource_type": "test",
            "fqn": ["p", name],
            "depends_on": {
                "nodes": parents,
                "macros": [WRAPPER] if name == "indirect" else [],
            },
            "raw_code": "{{ run_query(sql) }}" if name == "dynamic" else "",
        }
        for parent in parents:
            children[parent] = [*sequence(children[parent]), test]
    manifest.update(nodes=nodes, child_map=children)
    manifest["macros"] = {
        WRAPPER: {"depends_on": {"macros": ["macro.p.read"]}},
        "macro.p.read": {
            "macro_sql": "{% if execute %}{{ adapter.get_relation(d,s,t) }}{% endif %}"
        },
    }
    kept = dbt_state.KeptBuild(Path("state"), (), loads=LOADS)
    # No load mark for orders, and no rebuilt view to select its tests indirectly.
    now = Unloaded(
        views=("model.p.stg_a", "model.p.stg_o"),
        present_tables=TABLES,
        loads={ADS: LOADS[ADS]},
    )
    chosen = dbt_after_loads.unchanged(manifest, kept, now).narrowing.select
    assert "resource_type:test" not in chosen
    assert {name for name in inputs if f"fqn:p.{name}" in chosen} == inputs.keys() - {
        "ads"
    }
    manual = dbt_after_loads.unchanged_views(manifest, kept, now)
    assert "resource_type:test" in manual.narrowing.select


def test_a_generic_test_whose_failure_table_moves_runs_again() -> None:
    manifest = _tables()
    test = "test.p.unique_id"
    node = {
        "resource_type": "test",
        "fqn": ["p", "unique_id"],
        "depends_on": {"nodes": ["model.p.fct_a"]},
        "config": {"store_failures": True},
    }
    kept = dbt_state.KeptBuild(
        Path("state"),
        (),
        uncompared={test: ["model.p.fct_a"]},
        failure_tables={test: "audit.unique_id"},
        loads=LOADS,
    )
    now = Unloaded(present_tables=TABLES, loads=LOADS)

    for schema in ("audit", "new_audit"):
        updated = {**node, "relation_name": f"{schema}.unique_id"}
        manifest["nodes"] = {**mapping(manifest["nodes"]), test: updated}
        chosen = dbt_after_loads.unchanged(manifest, kept, now).narrowing.select
        assert ("fqn:p.unique_id" in chosen) == (schema == "new_audit")
        # A draft always has its own namespace for failures.
        draft = dbt_state.draft_changes(manifest, kept, now, ["model.p.fct_o"])
        assert "fqn:p.unique_id+" not in draft.select


def test_a_dataset_with_no_load_log_counts_as_changed() -> None:
    known = {ADS: LOADS[ADS]}

    assert _left(_tables(), known) == ("model.p.fct_a",)
    # Nor is a mark the kept build did not read equal to one read now.
    kept = dbt_state.KeptBuild(Path("state"), (), loads=known)
    assert _left(_tables(), kept=kept) == ("model.p.fct_a",)


def test_a_table_missing_from_the_warehouse_or_left_out_before_is_built() -> None:
    kept = dbt_state.KeptBuild(Path("state"), ("model.p.fct_a",), loads=LOADS)

    present = tuple(table for table in TABLES if table != "model.p.fct_o")
    assert "model.p.fct_o" not in _left(_tables(), present=present)
    assert "model.p.fct_a" not in _left(_tables(), kept=kept)


def test_a_table_with_a_clients_hook_is_built() -> None:
    hook = {"sql": "insert into audit.refreshes select now()"}
    config = {"materialized": "table", "post-hook": [hook]}

    assert "model.p.fct_a" not in _left(_tables(fct_a={"config": config}))
    # Nor is a table that reads a model with one: the hook can change its rows.
    assert _left(_tables(fct_o={"config": config})) == ("model.p.fct_a",)


@pytest.mark.parametrize("kind", ["materialized_view", "view", "ephemeral"])
def test_only_tables_and_incremental_models_are_left(kind: str) -> None:
    assert "model.p.fct_a" not in _left(
        _tables(fct_a={"config": {"materialized": kind}})
    )
    incremental = _tables(fct_a={"config": {"materialized": "incremental"}})
    assert "model.p.fct_a" in _left(incremental)


@pytest.mark.parametrize(
    "macro", [dbt_state.UNION_CONNECTIONS, "macro.dbt.run_query", WRAPPER]
)
def test_a_table_whose_sql_reads_the_warehouse_is_built(macro: str) -> None:
    reads = {"nodes": ["model.p.stg_a"], "macros": [macro]}
    manifest = _tables(fct_a={"depends_on": reads})
    # A macro of the client's that queries the warehouse for its models.
    manifest["macros"] = {WRAPPER: {"depends_on": {"macros": ["macro.dbt.statement"]}}}

    assert "model.p.fct_a" not in _left(manifest)


def test_a_table_downstream_of_a_seed_dbt_compares_by_path_is_built() -> None:
    manifest = _tables(fct_a={"depends_on": {"nodes": ["seed.p.big"], "macros": []}})
    nodes = mapping(manifest["nodes"])
    seed = {"resource_type": "seed", "fqn": ["p", "big"], "checksum": {"name": "path"}}
    manifest["nodes"] = {**nodes, "seed.p.big": seed}
    manifest["child_map"] = {
        **mapping(manifest["child_map"]),
        "seed.p.big": ["model.p.fct_a"],
    }

    assert "model.p.fct_a" not in _left(manifest)


def test_unchanged_unit_test_does_not_force_unrelated_view_tests() -> None:
    test = {"depends_on": {"nodes": ["model.p.stg_a"]}, "expect": {"rows": [1]}}
    manifest = {**_tables(), "unit_tests": {UNIT_TEST: test}}
    kept = dbt_state.KeptBuild(
        Path("state"), (), loads=LOADS, unit_tests={UNIT_TEST: test}
    )
    views = ("model.p.stg_a", "model.p.stg_o")
    orders = Unloaded(views=views, loads={**LOADS, ORDERS: "raw_orders=6:3"})
    ads = Unloaded(views=views, loads={**LOADS, ADS: "raw_ads=8:2"})

    # Rebuilding the ads view eagerly selects all of its data tests.
    after_orders = dbt_after_loads.unchanged(manifest, kept, orders)
    assert "model.p.stg_a" in after_orders.views
    assert "resource_type:unit_test" not in after_orders.narrowing.select
    assert "model.p.stg_a" not in dbt_after_loads.unchanged(manifest, kept, ads).views

    test_changed = {**test, "expect": {"rows": [2]}}
    manifest["unit_tests"] = {UNIT_TEST: test_changed}
    after_edit = dbt_after_loads.unchanged(manifest, kept, orders)
    assert "fqn:p.stg_a" in after_edit.narrowing.select


def test_a_table_whose_unit_test_is_new_or_changed_is_built() -> None:
    test = {"depends_on": {"nodes": ["model.p.fct_a"]}, "expect": {"rows": [1]}}
    manifest = {**_tables(), "unit_tests": {UNIT_TEST: test}}
    same = dbt_state.KeptBuild(
        Path("state"), (), loads=LOADS, unit_tests={UNIT_TEST: test}
    )
    other = {**test, "expect": {"rows": [999]}}
    changed = dbt_state.KeptBuild(
        Path("state"), (), loads=LOADS, unit_tests={UNIT_TEST: other}
    )

    assert "model.p.fct_a" in _left(manifest, kept=same)
    # dbt runs a unit test only when it builds the test's model.
    assert "model.p.fct_a" not in _left(manifest, kept=changed)
    assert "model.p.fct_a" not in _left(manifest)


@pytest.mark.parametrize(
    "sql",
    [
        "{% if execute %}{{ run_query('select 1') }}{% endif %} select 1",
        "select {{ adapter.get_relation('a', 'b', 'c') }}",
    ],
)
def test_a_table_whose_sql_may_read_the_warehouse_unseen_is_built(sql: str) -> None:
    # dbt parses without running an execute branch, so lists no macro of it.
    manifest = _tables(fct_o={"raw_code": sql})

    assert _left(manifest) == ("model.p.fct_a",)


def test_tables_downstream_of_a_node_that_reads_another_node_are_built() -> None:
    reads = {"model.p.stg_o": ["model.client.orders"]}
    kept = dbt_state.KeptBuild(Path("state"), (), uncompared=reads, loads=LOADS)

    assert _left(_tables(), kept=kept) == ("model.p.fct_a",)


@pytest.mark.parametrize("kind", ["seed", "snapshot"])
def test_a_table_downstream_of_a_hooked_seed_or_snapshot_is_built(kind: str) -> None:
    id_ = f"{kind}.p.rates"
    manifest = _tables(fct_a={"depends_on": {"nodes": [id_], "macros": []}})
    hook = {"sql": "update rates set rate = 2"}
    node = {"resource_type": kind, "fqn": ["p", "rates"]}
    hooked = {**node, "config": {"post-hook": [hook]}}
    children = {**mapping(manifest["child_map"]), id_: ["model.p.fct_a"]}
    manifest["child_map"] = children

    manifest["nodes"] = {**mapping(manifest["nodes"]), id_: {**node, "config": {}}}
    assert "model.p.fct_a" in _left(manifest)
    manifest["nodes"] = {**mapping(manifest["nodes"]), id_: hooked}
    assert "model.p.fct_a" not in _left(manifest)


def test_tables_downstream_of_a_custom_materialization_are_built() -> None:
    # What a materialization of the client's writes on each build is unknown.
    manifest = _tables(fct_o={"config": {"materialized": "append_log"}})

    assert _left(manifest) == ("model.p.fct_a",)


def test_snowflake_leaves_tables_and_re_creates_every_view() -> None:
    found = dbt_after_loads.unchanged(
        _tables("snowflake"),
        dbt_state.KeptBuild(Path("state"), (), loads=LOADS),
        Unloaded(
            views=("model.p.stg_a", "model.p.stg_o"),
            present_tables=TABLES,
            loads=LOADS,
        ),
    )

    assert found.views == ()
    assert found.tables == TABLES
    assert {"fqn:p.stg_a", "fqn:p.stg_o"} <= set(found.narrowing.select)


def test_views_and_tables_are_left_together() -> None:
    found = dbt_after_loads.unchanged(
        _tables(),
        dbt_state.KeptBuild(Path("state"), (), loads=LOADS),
        Unloaded(
            views=("model.p.stg_a", "model.p.stg_o"),
            present_tables=TABLES,
            loads={**LOADS, ORDERS: "raw_orders=6:3"},
        ),
    )

    assert found.views == ("model.p.stg_a", "model.p.stg_o")
    assert found.tables == ("model.p.fct_a",)
    # A unit test runs with its model, so none is selected on its own.
    assert found.narrowing.select == (
        "state:modified+",
        *TYPES,
        "fqn:p.fct_both",
        "fqn:p.fct_o",
        "fqn:p.fct_top",
    )
