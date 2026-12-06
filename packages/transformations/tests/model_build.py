"""Build deterministic fixtures in disposable files through the model gates.

dbt runs through ``analytics-dbt``, so the client configuration that
``ANALYTICS_CLIENT_CONFIG`` names chooses the enabled sources.

The gates are the manifest checks, ``dbt build`` with every data and unit test,
the check of what each compiled model reads, and a comparison of each built
model's output columns and types with its declarations, including decimal
precision and scale.
"""

import json
import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest

from analytics_transformations.client_dbt import executable
from analytics_transformations.layer_dependencies import governed_projects
from analytics_transformations.manifest_checks import check_compiled, check_manifest
from analytics_transformations.manifest_values import (
    mapping,
    read_json,
    sequence,
    text,
)
from tests.client_files import write_client

ROOT = Path(__file__).parents[1]


def utc(*parts: int) -> datetime:
    """A UTC instant as staging stores it, and DuckDB returns it: without a
    zone."""
    year, month, day, *rest = parts
    return datetime(year, month, day, *rest, tzinfo=UTC).replace(tzinfo=None)


def run_dbt(command: Sequence[str], env: Mapping[str, str], timeout: int) -> None:
    """Run dbt through analytics-dbt; raise with its console output on failure."""
    target = Path(command[command.index("--target-path") + 1])
    target.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        [executable("analytics-dbt"), *command[1:]],
        env={**env, "DBT_LOG_PATH": str(target)},
        timeout=timeout,
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        raise RuntimeError(f"dbt {command[1]} failed:\n{result.stdout}{result.stderr}")


def _options(project: Path, target: Path) -> list[str]:
    return [
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(ROOT / "dbt"),
        "--target-path",
        str(target),
        "--no-partial-parse",
    ]


def build_models(
    database: Path,
    *,
    namespace: str,
    project: Path = ROOT / "dbt",
    timeout: int = 240,
) -> Path:
    """Build every node in the test-owned file; return the build artifacts."""
    env = dict(os.environ)
    env.update(
        ANALYTICS_ENVIRONMENT="ci",
        DBT_NAMESPACE=namespace,
        DUCKDB_PATH=str(database),
    )
    artifacts = database.parent / "target"
    parsed, built = artifacts / "parse", artifacts / "build"
    run_dbt(["dbt", "parse", *_options(project, parsed)], env, timeout)
    check_manifest(read_json(parsed / "manifest.json"), namespace=namespace)
    run_dbt(["dbt", "build", *_options(project, built)], env, timeout)
    check_compiled(read_json(built / "manifest.json"))
    validate_outputs(
        database,
        read_json(built / "manifest.json"),
        namespace=namespace,
        project=project,
        target=artifacts / "validate-outputs",
        timeout=timeout,
    )
    return built


@dataclass(frozen=True)
class Staging:
    """What a staging test module builds: its sources, the namespace their
    schemas take, and the SQL that writes their raw fixture tables.

    Staging is tested through real DuckDB builds of raw-shaped fixtures
    (ADR 0026)."""

    sources: tuple[str, ...]
    namespace: str
    raw: str = ""

    def build(
        self, monkeypatch: pytest.MonkeyPatch, database: Path, change: str = ""
    ) -> Path:
        """Write the raw tables into ``database`` and run ``change`` on them,
        then build the sources through the model gates; return the build
        artifacts."""
        if self.raw or change:
            with duckdb.connect(str(database)) as db:
                _ = db.execute(self.raw + change)
        for name, value in write_client(database.parent, *self.sources).items():
            monkeypatch.setenv(name, value)
        return build_models(database, namespace=self.namespace)


def rows(database: Path, sql: str) -> list[tuple[object, ...]]:
    """The rows ``sql`` returns from ``database``, opened read-only."""
    with duckdb.connect(str(database), read_only=True) as db:
        return db.execute(sql).fetchall()


def validate_outputs(
    database: Path,
    manifest_value: object,
    *,
    namespace: str,
    project: Path,
    target: Path,
    timeout: int = 240,
) -> None:
    """Validate built outputs, including ephemeral SQL, without rebuilding."""
    env = os.environ | {
        "ANALYTICS_ENVIRONMENT": "ci",
        "DBT_NAMESPACE": namespace,
        "DUCKDB_PATH": str(database),
    }
    manifest = mapping(manifest_value)
    nodes = mapping(manifest.get("nodes"))
    projects = governed_projects(manifest)
    outputs: list[dict[str, object]] = []
    for node_id, value in sorted(nodes.items()):
        node = mapping(value)
        if (
            node.get("resource_type") != "model"
            or node.get("package_name") not in projects
        ):
            continue
        config = mapping(node.get("config"))
        # Ephemeral SQL has dbt's injected CTEs; other models are read directly.
        sql = (
            text(node.get("compiled_code"))
            if config.get("materialized") == "ephemeral"
            else "select * from " + text(node.get("relation_name"))
        )
        # Only type declarations: full column metadata can exceed Linux's
        # per-argument limit for a moderately sized project.
        columns = {
            name: {"name": name, "data_type": mapping(column).get("data_type")}
            for name, column in mapping(node.get("columns")).items()
        }
        outputs.append({"model_id": node_id, "sql": sql, "columns": columns})
    _ = sequence(outputs)
    run_dbt(
        [
            "dbt",
            "run-operation",
            "validate_model_outputs",
            *_options(project, target),
            "--args",
            json.dumps({"outputs": outputs}),
        ],
        env,
        timeout,
    )
