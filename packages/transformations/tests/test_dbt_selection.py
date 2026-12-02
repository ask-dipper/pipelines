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
from analytics_client_config import CONNECTION_SOURCES, SOURCE_NAMES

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
                r"',?([a-z_.]+)' in (?:',' ~ )?env_var\('ANALYTICS_ENABLED_SOURCES'\)",
                path.read_text().replace("''", "'"),
            ),
        )
    }
    assert gated == {
        "meta_ads_breakdowns",
        "meta_ads_hourly",
        "meta_ads_insights",
        "meta_ads_objects",
        "google_ads",
        "google_search_console",
        "tiktok_ads",
        "klaviyo",
        "okendo",
        "postscript",
        "rivo",
        "roster",
        "fairing",
        "gorgias",
        "northbeam",
        "loop_returns",
        "shopify_costs",
        "shopify_customers",
        "shopify_discounts",
        "shopify_gift_cards",
        "shopify_inventory",
        "shopify_inventory_history",
        "shopify_landing_pages",
        "shopify_orders",
        "shopify_products",
        "shopify_sessions",
        "shopify_store_credit_summaries",
        "shopify_store_credit_transactions",
        "shopify_subscriptions",
        "veracore.",
    }
    enabled = dbt_selection.ENV["ANALYTICS_ENABLED_SOURCES"].split(",")
    # BigQuery, Snowflake and Google Sheets connections hold the client's own
    # tables, which no toolkit model reads.
    assert enabled == sorted(
        [
            "google_sheets.catalog",
            "veracore.oms",
            *(name for name in SOURCE_NAMES if name not in CONNECTION_SOURCES),
        ]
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


def _project_gates(
    project: dict[str, object],
) -> list[tuple[str, str, str]]:
    """Every (section, folder, +enabled expression) gate in dbt_project.yml."""
    gates: list[tuple[str, str, str]] = []
    for section, path in (
        ("models", ("models", "analytics_toolkit", "staging")),
        ("sources", ("sources", "analytics_toolkit", "staging")),
        ("data_tests", ("data_tests", "analytics_toolkit")),
    ):
        node = project
        for key in path:
            node = cast(dict[str, object], node[key])
        for name, value in node.items():
            if name.startswith("+") or not isinstance(value, dict):
                continue
            enabled = cast(dict[str, object], value).get("+enabled")
            if isinstance(enabled, str):
                gates.append((section, name, enabled))
    return gates


def test_dbt_project_gates_match_declared_sources() -> None:
    """Every +enabled gate in dbt_project.yml names a declared source and uses
    the <source>. prefix form iff the source takes named connections."""
    project = cast(
        dict[str, object],
        yaml.safe_load((ROOT / "dbt/dbt_project.yml").read_text()),
    )
    connection_dbt_sources = _dbt_connection_sources()
    gates = _project_gates(project)
    assert gates
    staging_folders = {
        path.name
        for path in (ROOT / "dbt/models/staging").iterdir()
        if path.is_dir() and not path.name.startswith("_")
    }
    model_gates = {folder for section, folder, _ in gates if section == "models"}
    source_gates = {folder for section, folder, _ in gates if section == "sources"}
    assert model_gates == staging_folders, (
        f"Missing or extra staging model +enabled gates: "
        f"missing={sorted(staging_folders - model_gates)}, "
        f"extra={sorted(model_gates - staging_folders)}"
    )
    assert source_gates == staging_folders, (
        f"Missing or extra staging source +enabled gates: "
        f"missing={sorted(staging_folders - source_gates)}, "
        f"extra={sorted(source_gates - staging_folders)}"
    )
    for section, folder, expr in gates:
        assert folder in SOURCE_NAMES, (
            f"dbt_project.yml {section}.{folder}: {folder!r} is not in SOURCE_NAMES"
        )
        if folder in CONNECTION_SOURCES:
            expected = (
                f"{{{{ ',{folder}.' in ',' ~ env_var('ANALYTICS_ENABLED_SOURCES') }}}}"
            )
            assert expr == expected, (
                f"dbt_project.yml {section}.{folder}: connection source must gate "
                f"with {expected!r}, got {expr!r}"
            )
            assert folder in connection_dbt_sources, (
                f"dbt_project.yml {section}.{folder}: connection source has no "
                "meta.connections: true in its source YAML"
            )
        else:
            expected = (
                f"{{{{ '{folder}' in "
                "env_var('ANALYTICS_ENABLED_SOURCES').split(',') }}"
            )
            assert expr == expected, (
                f"dbt_project.yml {section}.{folder}: single source must gate "
                f"with {expected!r}, got {expr!r}"
            )
            assert folder not in connection_dbt_sources, (
                f"dbt_project.yml {section}.{folder}: non-connection source sets "
                "meta.connections: true"
            )


def test_dbt_staging_source_yaml_follows_unified_naming_and_connection_rules() -> None:
    """Every staging ``*__sources.yml`` follows unified raw naming (ADR 0069)
    and keeps connection sources free of copied database/schema Jinja (#213)."""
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
            if meta.get("connections") is True:
                assert "database" not in entry, (
                    f"{path.name}: connection source must not define database Jinja"
                )
                assert "schema" not in entry, (
                    f"{path.name}: connection source must not define schema Jinja"
                )
                assert "raw_file" not in meta, (
                    f"{path.name}: connection source must not define meta.raw_file"
                )
            else:
                expected_schema = f"raw_{folder}"
                expected_file = f"{folder}/local/{folder}.duckdb"
                assert entry.get("schema") == expected_schema, (
                    f"{path.name}: expected schema {expected_schema!r}, "
                    f"got {entry.get('schema')!r}"
                )
                assert meta.get("raw_file") == expected_file, (
                    f"{path.name}: expected meta.raw_file {expected_file!r}, "
                    f"got {meta.get('raw_file')!r}"
                )
                database = cast(str, entry.get("database", ""))
                assert expected_schema in database, (
                    f"{path.name}: database expression must attach {expected_schema!r}"
                )
