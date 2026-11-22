"""analytics-check-client checks a client's dbt project offline."""

import json
import os
import shutil
import subprocess
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import cast

import duckdb
import pytest

from analytics_transformations import check_client as check_client_module
from analytics_transformations.check_client import (
    CheckFailed,
    check_client,
    create_raw,
)
from analytics_transformations.client_dbt import executable
from analytics_transformations.manifest_values import mapping, read_json, sequence

ROOT = Path(__file__).parents[1]
SAMPLE = ROOT.parents[1] / "examples" / "sample-client"


def _sources(**columns: dict[str, object]) -> dict[str, object]:
    return {
        "sources": {
            "source.analytics_toolkit.shop.orders": {
                "database": "raw_shop",
                "schema": "shop_raw",
                "identifier": "orders",
                "meta": {"raw_file": "shop/local/shop.duckdb"},
                "columns": {
                    "order_id": {"data_type": "text"},
                    "total_amount": {"data_type": "decimal(38, 9)"},
                    "processed_at": {"data_type": "timestamp"},
                },
            },
            "source.client.sheets.targets": {
                "database": "warehouse",
                "schema": "sheets",
                "identifier": "Targets",
                "meta": {},
                "columns": columns or {"target": {"data_type": "bigint"}},
            },
        }
    }


def _columns(path: Path, table: str) -> list[tuple[object, ...]]:
    with duckdb.connect(str(path), read_only=True) as db:
        assert db.execute(f"select count(*) from {table}").fetchall() == [(0,)]
        return db.execute(
            "select column_name, data_type from information_schema.columns "
            f"where table_schema || '.' || table_name = '{table}' "
            "order by ordinal_position"
        ).fetchall()


def test_empty_raw_relations_follow_source_declarations(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    create_raw(_sources(), warehouse=warehouse, raw_root=tmp_path / "raw")
    # A source in another database lives in its own raw file, which
    # attach_raw_files() attaches; others live in the warehouse itself.
    assert _columns(tmp_path / "raw/shop/local/shop.duckdb", "shop_raw.orders") == [
        ("order_id", "VARCHAR"),
        ("total_amount", "DECIMAL(38,9)"),
        ("processed_at", "TIMESTAMP"),
    ]
    assert _columns(warehouse, "sheets.Targets") == [("target", "BIGINT")]


def test_untyped_source_columns_fail(tmp_path: Path) -> None:
    manifest = _sources(target={"description": "Monthly target"})
    with pytest.raises(CheckFailed, match="sheets.targets.*target.*data_type"):
        create_raw(manifest, warehouse=tmp_path / "warehouse.duckdb", raw_root=tmp_path)


def test_source_in_another_database_needs_a_raw_file(tmp_path: Path) -> None:
    manifest = _sources()
    del manifest["sources"]["source.analytics_toolkit.shop.orders"]["meta"]  # pyright: ignore[reportIndexIssue]  # The fixture's nested values are typed object.
    with pytest.raises(CheckFailed, match="shop.orders.*raw_file"):
        create_raw(manifest, warehouse=tmp_path / "warehouse.duckdb", raw_root=tmp_path)


def _client(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    """A copy of the sample client, and the environment its image provides."""
    client = tmp_path / "sample-client"
    _ = shutil.copytree(SAMPLE, client, ignore=shutil.ignore_patterns("target"))
    env = {
        **os.environ,
        "ANALYTICS_CLIENT_CONFIG": str(client / "client.yaml"),
        "ANALYTICS_TOOLKIT_DBT": str(ROOT / "dbt"),
        "DBT_PROJECT_DIR": str(client / "transform"),
        "DBT_PROFILES_DIR": str(ROOT / "dbt"),
    }
    return client, env


# The client build runs every toolkit node its sources enable (ADR 0026).
CLIENT_BUILD = pytest.mark.dbt("fqn:*", "source:*")


@CLIENT_BUILD
def test_sample_client_passes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _, env = _client(tmp_path)
    work = tmp_path / "work"
    calls: list[tuple[object, dict[str, object]]] = []
    run = cast(
        Callable[..., subprocess.CompletedProcess[str | bytes | None]], subprocess.run
    )

    def record(
        *args: object, **options: object
    ) -> subprocess.CompletedProcess[str | bytes | None]:
        calls.append((args[0] if args else options.get("args"), options))
        return run(*args, **options)

    monkeypatch.setattr(check_client_module.subprocess, "run", record)
    check_client(env, work)
    # Reuse the real commands' environments and generated lint config below;
    # do not repeat deps, parse, raw-table setup or the full build for failures.
    model = work / "project/models/marts/fct_orders__daily.sql"
    lint = [
        executable("sqlfluff"),
        "lint",
        "--config",
        str(work / "sqlfluff.cfg"),
        str(model),
    ]
    assert lint in [command for command, _ in calls]
    lint_options = next(options for command, options in calls if command == lint)
    build = [
        executable("analytics-dbt"),
        "build",
        "--project-dir",
        str(work / "project"),
    ]
    build_options = next(options for command, options in calls if command == build)
    results = mapping(read_json(work / "target/run_results.json"))
    assert any(
        result.get("status") == "pass"
        and str(result.get("unique_id", "")).endswith(
            ".fct_orders__daily.fct_orders__daily_counts_non_test_orders_per_day"
        )
        for result in map(mapping, sequence(results["results"]))
    )
    original = model.read_text()
    assert "select" in original
    _ = model.write_text(original.replace("select", "SELECT", 1))
    assert run(lint, **lint_options, timeout=120).returncode != 0

    # Restore the lint mutation, then break only the non-test-order filter.
    assert "where not is_test" in original
    _ = model.write_text(original.replace("where not is_test", "where true"))
    result = run(
        [build[0], "test", *build[2:], "--select", "test_type:unit"],
        **build_options,
        timeout=120,
    )
    assert result.returncode != 0
    results = mapping(read_json(work / "target/run_results.json"))
    assert any(
        result.get("status") == "fail"
        and str(result.get("unique_id", "")).endswith(
            ".fct_orders__daily.fct_orders__daily_counts_non_test_orders_per_day"
        )
        for result in map(mapping, sequence(results["results"]))
    )
    # The check and mutations leave the client's checkout untouched.
    assert not (Path(env["DBT_PROJECT_DIR"]) / "dbt_packages").exists()
    assert (
        Path(env["DBT_PROJECT_DIR"]) / model.relative_to(work / "project")
    ).read_text() == original


def test_invalid_client_yaml_fails(tmp_path: Path) -> None:
    client, env = _client(tmp_path)
    _ = (client / "client.yaml").write_text("version: 1\n")
    with pytest.raises(CheckFailed, match="client.yaml"):
        check_client(env, tmp_path / "work")


@CLIENT_BUILD
def test_layer_violation_fails_the_manifest_checks(tmp_path: Path) -> None:
    client, env = _client(tmp_path)
    marts = client / "transform/models/marts"
    _ = (marts / "orders.sql").write_text(
        "select 1 as order_count\nfrom {{ ref('fct_orders__daily') }}\n"
    )
    with pytest.raises(CheckFailed, match="manifest checks.*orders"):
        check_client(env, tmp_path / "work")


@pytest.mark.parametrize("failed_step", ["deps", "parse", "lint", "build"])
def test_subprocess_failure_stops_client_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failed_step: str
) -> None:
    client, original_env = _client(tmp_path)
    original_env.update(
        ANALYTICS_ENVIRONMENT="production",
        DBT_TARGET_PATH=str(client / "target"),
        DUCKDB_PATH=str(client / "warehouse.duckdb"),
    )
    before = original_env.copy()
    work = tmp_path / "work"
    project = work / "project"
    model = "models/marts/fct_orders__daily.sql"
    manifest: dict[str, object] = {
        "metadata": {"project_name": "client"},
        "nodes": {
            "model.client.fct_orders__daily": {
                "resource_type": "model",
                "package_name": "client",
                "original_file_path": model,
            }
        },
        "sources": {},
    }
    calls: list[tuple[str, str]] = []

    def run(
        command: list[str], *, env: Mapping[str, str], check: bool
    ) -> subprocess.CompletedProcess[str]:
        step = command[1]
        calls.append((Path(command[0]).name, step))
        assert not check
        assert env["ANALYTICS_ENVIRONMENT"] == "ci"
        assert env["DBT_PROJECT_DIR"] == str(project)
        assert env["DBT_NAMESPACE"] == "client_check"
        assert env["DUCKDB_PATH"] == str(work / "warehouse.duckdb")
        assert env["DBT_RAW_ROOT"] == str(work / "raw")
        assert env["DBT_TARGET_PATH"] == str(work / "target")
        assert env["DBT_LOG_PATH"] == str(work / "logs")
        assert env["DBT_PROFILES_DIR"] == original_env["DBT_PROFILES_DIR"]
        assert (project / model).read_text() == (
            client / "transform" / model
        ).read_text()
        if step == "lint":
            assert env["DBT_TARGET"] == "local"
            assert command[2:] == [
                "--config",
                str(work / "sqlfluff.cfg"),
                str(project / model),
            ]
        else:
            assert command[2:] == ["--project-dir", str(project)]
        returncode = 17 if step == failed_step else 0
        if step == "parse" and not returncode:
            target = Path(env["DBT_TARGET_PATH"])
            target.mkdir()
            _ = (target / "manifest.json").write_text(json.dumps(manifest))
        return subprocess.CompletedProcess(command, returncode)

    # Real manifest checks stay covered by the passing client and layer failure.
    # Real SQL lint and dbt unit tests stay in the sample and passing-client lanes;
    # only the tools' nonzero returns are injected here.
    def check_manifest(value: object, *, namespace: str) -> None:
        assert value == manifest
        assert namespace == "client_check"

    monkeypatch.setattr(check_client_module.subprocess, "run", run)
    monkeypatch.setattr(check_client_module, "check_manifest", check_manifest)
    tool = "sqlfluff" if failed_step == "lint" else "dbt"
    with pytest.raises(CheckFailed) as failure:
        check_client(original_env, work)
    assert str(failure.value) == f"{tool} {failed_step} failed (exit 17); see above"
    steps = ["deps", "parse", "lint", "build"]
    assert calls == [
        ("sqlfluff" if step == "lint" else "analytics-dbt", step)
        for step in steps[: steps.index(failed_step) + 1]
    ]
    assert original_env == before
    assert not (client / "target").exists()
    assert not (client / "warehouse.duckdb").exists()
    assert not (client / "transform/dbt_packages").exists()
