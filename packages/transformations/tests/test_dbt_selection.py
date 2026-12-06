"""Declared dbt tests run only when their nodes or code change (ADR 0026)."""

import json
import os
import re
import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import cast

import pytest
import yaml
from analytics_client_config import CONNECTION_SOURCES, SAMPLE_SOURCES, SOURCE_NAMES

from tests import dbt_selection

ROOT = Path(__file__).parents[1]
SAMPLE = "tests/fixtures/selection"
LOOP_TEST = ROOT / "tests" / "test_loop_returns_staging.py"
ORDERS = "model.selection_fixture.stg_shop__orders"
# The tests select nodes of a sample project, so they run when the selection
# code or the sample changes, not when real models change (ADR 0026).
pytestmark = pytest.mark.dbt(files=(SAMPLE,))
_CACHED = (
    dbt_selection._manifest,  # pyright: ignore[reportPrivateUsage]  # The test clears the caches of private dbt_selection helpers.
    dbt_selection._all,  # pyright: ignore[reportPrivateUsage]  # The test clears the caches of private dbt_selection helpers.
    dbt_selection.selected,
    dbt_selection.modified,
)


def _clear() -> None:
    for cached in _CACHED:
        cached.cache_clear()


@pytest.fixture
def sample(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """Point selection at a copy of the sample project."""
    project = tmp_path / "current"
    _ = shutil.copytree(ROOT / SAMPLE, project)
    monkeypatch.setattr(dbt_selection, "PROJECT", project)
    _clear()
    yield project
    # Selection of the real project caches with the same keys.
    _clear()


@pytest.fixture
def base(sample: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A base checkout identical to the current package and sample project."""
    base = tmp_path / "base"
    _ = shutil.copytree(sample, base / "dbt")
    for folder in ("tests", "src"):
        _ = shutil.copytree(
            ROOT / folder,
            base / folder,
            ignore=shutil.ignore_patterns("target", "logs", "__pycache__"),
        )
    monkeypatch.setenv("DBT_CHECKS", "changed")
    monkeypatch.setenv("DBT_BASE_PROJECT", str(base))
    return base


def test_modes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DBT_CHECKS", "none")
    assert not dbt_selection.runs(LOOP_TEST, ("+stg_loop_returns__headers",))
    monkeypatch.setenv("DBT_CHECKS", "all")
    assert dbt_selection.runs(LOOP_TEST, ("+stg_loop_returns__headers",))
    monkeypatch.setenv("DBT_CHECKS", "some")
    with pytest.raises(ValueError, match="DBT_CHECKS"):
        _ = dbt_selection.mode()


def test_changed_node_runs_only_tests_that_select_it(base: Path) -> None:
    unchanged = ("+stg_shop__orders",)
    assert not dbt_selection.runs(LOOP_TEST, unchanged)
    model = base / "dbt/models/staging/stg_shop__orders.sql"
    _ = model.write_text(model.read_text() + "\n-- base revision\n")
    dbt_selection.modified.cache_clear()
    assert dbt_selection.runs(LOOP_TEST, unchanged)
    assert not dbt_selection.runs(LOOP_TEST, ("+stg_shop__returns",))


def test_changed_model_skips_tests_that_share_only_a_data_test(base: Path) -> None:
    """A data test across staging and marts does not tie staging tests to marts."""
    staging = ("+path:models/staging",)
    model = base / "dbt/models/marts/fct_orders.sql"
    _ = model.write_text(model.read_text() + "\n-- base revision\n")
    dbt_selection.modified.cache_clear()
    assert dbt_selection.runs(LOOP_TEST, ("+fct_orders",))
    assert not dbt_selection.runs(LOOP_TEST, staging)
    # A change to the shared data test itself runs both.
    check = base / "dbt/tests/fct_orders_reconcile_staging.sql"
    _ = check.write_text(check.read_text() + "\n-- base revision\n")
    dbt_selection.modified.cache_clear()
    assert dbt_selection.runs(LOOP_TEST, staging)


def test_changed_macro_runs_every_declared_test(base: Path) -> None:
    """A hook, the parser or run-operation calls macros no node names, so
    state comparison cannot say which tests a macro change affects."""
    unchanged = ("+stg_shop__orders",)
    assert not dbt_selection.runs(LOOP_TEST, unchanged)
    macros = base / "dbt/macros"
    macros.mkdir()
    _ = (macros / "drops.sql").write_text("{% macro drop_source() %}{% endmacro %}\n")
    assert dbt_selection.runs(LOOP_TEST, unchanged)
    assert dbt_selection.runs(LOOP_TEST, (), (f"{SAMPLE}/tests",))


@pytest.mark.parametrize(
    "changed",
    [
        "tests/test_loop_returns_staging.py",
        "tests/conftest.py",
        # Imported by test_output_types_adapters through tests.model_build.
        "src/analytics_transformations/manifest_checks.py",
    ],
)
def test_changed_test_code_runs_its_tests(base: Path, changed: str) -> None:
    module = (
        LOOP_TEST
        if changed.startswith("tests/")
        else ROOT / "tests/test_output_types_adapters.py"
    )
    selectors = ("+stg_shop__orders",)
    assert not dbt_selection.runs(module, selectors)
    _ = (base / changed).write_text("# base revision\n")
    assert dbt_selection.runs(module, selectors)


@pytest.mark.parametrize("change", ["edit", "add", "remove"])
def test_changed_project_file_runs_tests_that_declare_it(
    base: Path, change: str
) -> None:
    """A test that copies package files, such as the macros, runs when they change."""
    files = (f"{SAMPLE}/models",)
    assert not dbt_selection.runs(LOOP_TEST, (), files)
    model = base / SAMPLE / "models/marts/fct_orders.sql"
    if change == "edit":
        _ = model.write_text(model.read_text() + "\n-- base revision\n")
    elif change == "add":
        model.unlink()
    else:
        _ = (model.parent / "removed.sql").write_text("-- removed\n")
    assert dbt_selection.runs(LOOP_TEST, (), files)
    assert not dbt_selection.runs(LOOP_TEST, (), (f"{SAMPLE}/tests",))


@pytest.mark.usefixtures("sample")
def test_undeclared_nodes_include_sources_and_ignore_other_projects() -> None:
    executed = {ORDERS, "model.sample_fixture.fct_observations"}
    assert not dbt_selection.undeclared(executed, ("+stg_shop__orders",))
    # A model's sources are part of what it executes.
    sources = dbt_selection.undeclared(executed, ("stg_shop__orders",))
    assert sources == {"source.selection_fixture.shop.orders"}
    assert ORDERS in dbt_selection.undeclared(executed, ())
    with pytest.raises(ValueError, match="choose no nodes"):
        _ = dbt_selection.selected(("missing_model",))


@pytest.mark.dbt("fqn:*", "source:*")
def test_selection_enables_every_source() -> None:
    """A disabled model has no dependencies, so selection would miss changes."""
    gated = {
        source
        for path in (ROOT / "dbt").rglob("*")
        if path.suffix in {".sql", ".yml"}
        for source in cast(
            list[str],
            re.findall(
                # A gate on any named connection reads ',<source>.' in
                # ',' ~ env_var(...) (ADR 0067); it is listed as '<source>.'.
                r"',?([a-z0-9_.]+)' in "
                r"(?:',' ~ )?env_var\('ANALYTICS_ENABLED_SOURCES'\)",
                path.read_text().replace("''", "'"),
            ),
        )
    }
    # Every staging folder is a client.yaml source with a gate of its own.
    connections = _dbt_connection_sources()
    assert gated == {
        f"{path.name}." if path.name in connections else path.name
        for path in (ROOT / "dbt/models/staging").iterdir()
    }
    enabled = dbt_selection.ENV["ANALYTICS_ENABLED_SOURCES"].split(",")
    # Each sample connection is on by its own name, such as veracore.oms.
    assert enabled == sorted(
        f"{name}.{connection}" if name in CONNECTION_SOURCES else name
        for name, sample in SAMPLE_SOURCES.items()
        for connection in (sample if name in CONNECTION_SOURCES else [name])
    )


def _dbt_connection_sources() -> set[str]:
    """Toolkit dbt staging sources whose source YAML sets meta.connections: true."""
    found: set[str] = set()
    for path in sorted((ROOT / "dbt/models/staging").glob("*/*__sources.yml")):
        data = cast(dict[str, object], yaml.safe_load(path.read_text()))
        for entry in cast(list[dict[str, object]], data.get("sources", [])):
            config = cast(dict[str, object], entry.get("config", {}))
            meta = cast(dict[str, object], config.get("meta", entry.get("meta", {})))
            if meta.get("connections") is True:
                found.add(cast(str, entry["name"]))
    return found


def test_staging_connections_record_matches_dbt_source_yaml() -> None:
    """Keep fixtures/staging_connections.json equal to dbt meta.connections: true."""
    snapshot = ROOT / "tests/fixtures/staging_connections.json"
    expected = (
        json.dumps({"connection_sources": sorted(_dbt_connection_sources())}, indent=2)
        + "\n"
    )
    if os.environ.get("UPDATE_STAGING_CONNECTIONS"):
        _ = snapshot.write_text(expected)
    assert snapshot.is_file(), "No staging_connections.json record"
    assert snapshot.read_text() == expected


# The run of folder gates under ``staging:``, once for models and once for
# sources. The data_tests gate is indented less and is written by hand.
GATES = re.compile(r"(?:^ {6}\w+:\n {8}\+enabled: .*\n)+", re.MULTILINE)


def test_dbt_project_gates_are_built_from_the_staging_folders() -> None:
    """dbt_project.yml gates each staging folder on its client.yaml source,
    for models and for sources. dbt cannot loop there, so this test builds the
    lines. After adding or removing a staging folder, rewrite them with:

        UPDATE_DBT_GATES=1 uv run pytest tests/test_dbt_selection.py
    """
    path = ROOT / "dbt/dbt_project.yml"
    folders = sorted(p.name for p in (ROOT / "dbt/models/staging").iterdir())
    assert set(folders) <= set(SOURCE_NAMES)
    # Staging that reads every named connection is on while any is (ADR 0067).
    assert _dbt_connection_sources() == set(folders) & set(CONNECTION_SOURCES)
    enabled = {
        folder: "{{ "
        + (
            f"',{folder}.' in ',' ~ env_var('ANALYTICS_ENABLED_SOURCES')"
            if folder in CONNECTION_SOURCES
            else f"'{folder}' in env_var('ANALYTICS_ENABLED_SOURCES').split(',')"
        )
        + " }}"
        for folder in folders
    }
    gates = "".join(
        f'      {folder}:\n        +enabled: "{gate}"\n'
        for folder, gate in enabled.items()
    )
    expected, blocks = GATES.subn(lambda _: gates, path.read_text())
    assert blocks == 2, "Expected one run of gates under models and one under sources"
    if os.environ.get("UPDATE_DBT_GATES"):
        _ = path.write_text(expected)
    assert path.read_text() == expected
    # The lines sit where dbt reads them, and the hand-written gate on the
    # Shopify Orders data tests reads as its folder's does.
    project = cast(dict[str, dict[str, dict[str, object]]], yaml.safe_load(expected))
    name = cast(str, cast(dict[str, object], project)["name"])
    for section in ("models", "sources"):
        staging = cast(dict[str, object], project[section][name]["staging"])
        found = {
            folder: cast(dict[str, object], value)["+enabled"]
            for folder, value in staging.items()
            if not folder.startswith("+")
        }
        assert found == enabled, section
    tests = project["data_tests"][name]
    assert tests["shopify_orders"] == {"+enabled": enabled["shopify_orders"]}


# dbt renders a source's properties without the project's macros, so each
# source states this expression; the test holds every copy to it.
LOCAL_DATABASE = (
    "{{{{ '{}' if target.name == 'local' and env_var('DBT_RAW_ROOT', '') "
    "else target.database }}}}"
)


def test_dbt_staging_source_yaml_follows_unified_naming_and_connection_rules() -> None:
    """Every staging ``*__sources.yml`` follows unified raw naming (ADR 0069)
    and keeps connection sources free of copied database/schema Jinja. The
    raw file is never named: ``attach_raw_files()`` derives it."""
    for path in sorted((ROOT / "dbt/models/staging").glob("*/*__sources.yml")):
        folder = path.parent.name
        raw_text = path.read_text()
        assert not re.search(r"[A-Z0-9_]+_DATASET", raw_text), (
            f"{path.name}: must not reference *_DATASET environment variables"
        )
        data = cast(dict[str, object], yaml.safe_load(raw_text))
        sources = cast(list[dict[str, object]], data.get("sources", []))
        assert sources, f"{path.name}: expected at least one source entry"
        for entry in sources:
            config = cast(dict[str, object], entry.get("config", {}))
            meta = cast(dict[str, object], config.get("meta", entry.get("meta", {})))
            assert "raw_file" not in meta, f"{path.name}: names its raw file"
            if meta.get("connections") is True:
                assert "database" not in entry, (
                    f"{path.name}: connection source must not define database Jinja"
                )
                assert "schema" not in entry, (
                    f"{path.name}: connection source must not define schema Jinja"
                )
            else:
                expected_schema = f"raw_{folder}"
                assert entry.get("schema") == expected_schema, (
                    f"{path.name}: expected schema {expected_schema!r}, "
                    f"got {entry.get('schema')!r}"
                )
                assert entry.get("database") == LOCAL_DATABASE.format(
                    expected_schema
                ), f"{path.name}: database must be raw {expected_schema} on local"
