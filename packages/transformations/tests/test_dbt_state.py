"""Builds that read the namespace's last successful build (ADR 0079): a build
after loads leaves unchanged views in place. Also what a build keeps, and what
a build and a check select from it."""

import json
from pathlib import Path

import dagster as dg
import duckdb
import pytest
from analytics_client_config.run_tags import AFTER_LOADS

from analytics_transformations import dbt_state
from analytics_transformations.dbt_runs import (
    PARSED_MANIFEST,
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


@pytest.fixture(autouse=True)
def _one_day(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every build here reads the same reporting date unless a test moves it,
    so none depends on when it runs."""

    def today(_: object) -> str:
        return "2026-07-04"

    for module in (dbt_build, dbt_state):
        monkeypatch.setattr(module, "today", today)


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


# Tables a build the sensor starts may leave in place (ADR 0086): one reads
# raw orders through staging, the other reads no raw dataset.
FROM_ORDERS, FROM_NOTHING = "orders_counted", "constant"
MARTS = "local_marts"


def _with_tables(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    """A database with loaded raw orders and a project with both tables."""
    repo = toolkit_repository(tmp_path)
    config = "{{ config(schema='marts', materialized='table') }}\n"
    counted = f"select count(*) as orders from {{{{ ref('{TESTED}') }}}}\n"
    _ = commit_file(repo, f"transform/models/{FROM_ORDERS}.sql", config + counted)
    _ = commit_file(
        repo, f"transform/models/{FROM_NOTHING}.sql", config + "select 1 as id\n"
    )
    database = tmp_path / "warehouse.duckdb"
    write_raw(database, GOOD_ORDERS, GOOD_LINES)
    with duckdb.connect(str(database)) as con:
        _ = con.execute(
            "create table raw_shopify_orders._dlt_loads "
            "(load_id varchar, schema_name varchar, status bigint)"
        )
    _load(database, "1")
    return database, kept_env(tmp_path, repo)


def _load(database: Path, load_id: str) -> None:
    """Record a finished load of raw orders, as dlt does."""
    with duckdb.connect(str(database)) as con:
        _ = con.execute(
            "insert into raw_shopify_orders._dlt_loads values (?, 'orders', 0)",
            [load_id],
        )


def _mark_tables(database: Path) -> None:
    """Comment each table, so a table that is rebuilt loses the comment."""
    with duckdb.connect(str(database)) as con:
        for table in (FROM_ORDERS, FROM_NOTHING):
            _ = con.execute(f"comment on table {MARTS}.{table} is '{MARKER}'")


def _marked_tables(database: Path) -> set[str]:
    found = rows(
        database,
        "select table_name from duckdb_tables() "
        f"where schema_name = '{MARTS}' and comment = '{MARKER}'",
    )
    return {str(name) for (name,) in found}


def test_a_build_the_sensor_starts_leaves_tables_with_no_new_load(
    tmp_path: Path,
) -> None:
    database, env = _with_tables(tmp_path)
    first = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)

    second = dbt_build.build(env, by_sensor=True)

    assert first.kept_tables == 0
    assert second.kept_tables == 2
    assert _marked_tables(database) == {FROM_ORDERS, FROM_NOTHING}


def test_a_new_load_rebuilds_only_the_tables_that_read_its_dataset(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    database, env = _with_tables(tmp_path)
    # Neither parent of this test rebuilds, but the kept view sees new rows.
    cross = (
        "select 1 from {{ ref('constant') }} cross join "
        "{{ ref('stg_shopify_orders__order_tags') }} where false\n"
    )
    _ = commit_file(tmp_path / "client", "transform/tests/tags_count.sql", cross)
    _ = dbt_build.build(env, by_sensor=True)
    _ = capsys.readouterr()
    _mark_tables(database)
    _add_order(database)
    _load(database, "2")

    second = dbt_build.build(env, by_sensor=True)
    assert "PASS tags_count" in capsys.readouterr().out
    third = dbt_build.build(env, by_sensor=True)
    assert "PASS tags_count" not in capsys.readouterr().out

    assert second.kept_tables == 1
    assert _marked_tables(database) == {FROM_NOTHING}
    assert rows(database, f"select orders from {MARTS}.{FROM_ORDERS}") == [
        (len(GOOD_ORDERS) + 1,)
    ]
    # The build kept the load it read, so the next one leaves both.
    assert third.kept_tables == 2


def _children(database: Path) -> list[str]:
    """The raw tables that hold an order's nested rows."""
    found = rows(
        database,
        "select table_name from information_schema.columns where "
        "table_schema = 'raw_shopify_orders' and column_name = 'order_id' "
        "and table_name <> 'orders'",
    )
    return [str(name) for (name,) in found]


def test_rows_deleted_with_no_new_load_rebuild_the_tables_that_read_them(
    tmp_path: Path,
) -> None:
    database, env = _with_tables(tmp_path)
    _ = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)
    # A load deletes the orders its source no longer lists after dlt records
    # it, so a build may already have read its mark.
    gone = GOOD_ORDERS[0]["order_id"]
    tables = ("orders", *_children(database))
    with duckdb.connect(str(database)) as con:
        for table in tables:
            _ = con.execute(
                f"delete from raw_shopify_orders.{table} where order_id = ?", [gone]
            )

    built = dbt_build.build(env, by_sensor=True)

    assert built.kept_tables == 1
    assert _marked_tables(database) == {FROM_NOTHING}
    assert rows(database, f"select orders from {MARTS}.{FROM_ORDERS}") == [
        (len(GOOD_ORDERS) - 1,)
    ]


def _unit_test(expected: int) -> str:
    rows = f"{{rows: [{{id: {expected}}}]}}"
    return (
        "unit_tests:\n"
        f"  - name: constant_is_one\n    model: {FROM_NOTHING}\n"
        f"    given: []\n    expect: {rows}\n"
    )


def test_a_changed_unit_test_runs_though_its_table_has_no_new_load(
    tmp_path: Path,
) -> None:
    database, env = _with_tables(tmp_path)
    repo = tmp_path / "client"
    tests = "transform/models/unit_tests.yml"
    _ = commit_file(repo, tests, _unit_test(1))
    _ = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)

    unchanged = dbt_build.build(env, by_sensor=True)
    _ = commit_file(repo, tests, _unit_test(999))

    assert unchanged.kept_tables == 2
    with pytest.raises(dg.Failure, match="constant_is_one"):
        _ = dbt_build.build(env, by_sensor=True)


def test_a_build_started_by_hand_rebuilds_every_table(tmp_path: Path) -> None:
    database, env = _with_tables(tmp_path)
    _ = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)

    built = dbt_build.build(env)

    assert built.kept_tables == 0
    assert _marked_tables(database) == set()


def test_the_first_build_of_a_day_rebuilds_every_table(tmp_path: Path) -> None:
    database, env = _with_tables(tmp_path)
    _ = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)
    record = tmp_path / "state/local" / dbt_state.BUILD
    kept = mapping(read_json(record))
    _ = record.write_text(json.dumps({**kept, "day": "2020-01-01"}))

    built = dbt_build.build(env, by_sensor=True)

    assert built.kept_tables == 0
    assert _marked_tables(database) == set()


def test_a_dataset_without_a_load_log_rebuilds_its_tables(tmp_path: Path) -> None:
    database, env = _with_tables(tmp_path)
    with duckdb.connect(str(database)) as con:
        _ = con.execute("drop table raw_shopify_orders._dlt_loads")
    _ = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)

    built = dbt_build.build(env, by_sensor=True)

    assert built.kept_tables == 1
    assert _marked_tables(database) == {FROM_NOTHING}


@pytest.mark.parametrize(("tags", "left"), [({AFTER_LOADS: "a_load"}, 2), ({}, 0)])
def test_only_a_run_with_the_sensors_tag_leaves_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, tags: dict[str, str], left: int
) -> None:
    _, env = _with_tables(tmp_path)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    job = dbt_build.build_definitions(False).resolve_job_def(dbt_build.JOB_NAME)
    assert job.execute_in_process().success

    result = job.execute_in_process(tags=tags)

    [output] = [
        event
        for event in result.all_node_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    kept = output.step_output_data.metadata["kept_tables"]
    assert kept == dg.MetadataValue.int(left)


def test_a_build_that_ends_on_the_next_day_is_kept_as_of_its_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database, env = _with_tables(tmp_path)
    _ = dbt_build.build(env, by_sensor=True)
    # The day changes while the second build runs: after it first asks.
    days = iter(["2026-07-04"])

    def today(_: object) -> str:
        return next(days, "2026-07-05")

    for module in (dbt_build, dbt_state):
        monkeypatch.setattr(module, "today", today)
    _ = dbt_build.build(env, by_sensor=True)
    _mark_tables(database)

    built = dbt_build.build(env, by_sensor=True)

    assert built.kept_tables == 0
    assert _marked_tables(database) == set()
