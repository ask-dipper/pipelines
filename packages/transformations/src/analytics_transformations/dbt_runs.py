"""Run dbt for a Dagster job, through ``analytics-dbt``.

dbt reads the client's settings from client.yaml, writes its artifacts to a
folder the caller chooses, and runs with usage tracking off. A failed or
too-long command raises with a message; dbt's output goes to the run's logs.
A failed parse's message also holds dbt's error, such as a model that names a
source the project lacks: parse reads no warehouse, so its error holds no row.
No other command's message holds output of dbt's own. A model that failed
reports dbt's error where it is about the SQL, as when the SQL names a column
the table lacks, since such an error quotes the SQL and never a row; any other
error reports only its kind, such as Conversion Error."""

import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from analytics_transformations.client_dbt import executable
from analytics_transformations.manifest_values import mapping, read_json, sequence, text

TIMEOUT_SECONDS = 3 * 60 * 60
# What dbt prints before the error that stopped it.
ERROR_START = "Encountered an error:"
COLOR = re.compile(r"\x1b\[[0-9;]*m")
ERROR_LENGTH = 2000
# Errors about a statement's SQL, which quote the SQL and never a row: DuckDB's
# and Snowflake's words for them.
SQL_ERROR = re.compile(r"(?:Binder|Parser|Catalog) Error:|SQL compilation error:")
ERROR_KIND = re.compile(r"\b([A-Z][A-Za-z]* Error):")


@dataclass(frozen=True)
class Where:
    """The project a dbt command reads, the namespace it builds in, and the
    folder that receives its artifacts."""

    project: Path
    namespace: str
    target: Path


def command(env: Mapping[str, str], verb: str, where: Where) -> list[str]:
    return [
        executable("analytics-dbt"),
        verb,
        "--project-dir",
        str(where.project),
        "--profiles-dir",
        env.get("DBT_PROFILES_DIR", str(where.project)),
        "--target-path",
        str(where.target),
        "--no-partial-parse",
    ]


def dbt_error(output: str) -> str:
    """The error dbt printed last, on one line, without color; empty when it
    printed none."""
    _, found, error = COLOR.sub("", output).partition(ERROR_START)
    return " ".join(error.split())[:ERROR_LENGTH] if found else ""


def run_dbt(env: Mapping[str, str], verb: str, where: Where) -> None:
    """Run ``dbt <verb>``; raise RuntimeError when it fails or runs too long.
    The artifacts, such as ``run_results.json``, stay even when it fails."""
    run_env = {
        **env,
        "DBT_NAMESPACE": where.namespace,
        "DBT_LOG_PATH": str(where.target / "logs"),
        "DO_NOT_TRACK": "1",
    }
    # Only a parse's output is read, for its error; it still reaches the logs.
    read = verb == "parse"
    try:
        done = subprocess.run(
            command(env, verb, where),
            env=run_env,
            timeout=TIMEOUT_SECONDS,
            check=False,
            stdout=subprocess.PIPE if read else None,
            stderr=subprocess.STDOUT if read else None,
            text=True,
        )
    except subprocess.TimeoutExpired:
        message = f"dbt {verb} ran longer than {TIMEOUT_SECONDS} seconds"
        raise RuntimeError(message) from None
    output = done.stdout if read else ""
    _ = sys.stdout.write(output)
    if done.returncode != 0:
        message = f"dbt {verb} failed with exit code {done.returncode}"
        error = dbt_error(output)
        raise RuntimeError(f"{message}: {error}" if error else message)


def dbt_build(
    env: Mapping[str, str], project: Path, namespace: str, target: Path
) -> None:
    """Build ``project`` into ``namespace``; ``target`` receives dbt's
    artifacts, ``run_results.json`` among them, even when the build fails."""
    run_dbt(env, "build", Where(project, namespace, target))


@dataclass(frozen=True)
class NodeResult:
    """How one model, test, seed or snapshot fared, with no data of its own."""

    node: str
    status: str
    # Rows the warehouse reported for the statement, where it reports them.
    rows: int | None
    # Rows a test found that break it; 0 for a passing test.
    failures: int | None
    # Why a model, seed or snapshot failed (status error): dbt's error where
    # it is about the SQL, else only its kind. None for one that ran.
    error: str | None = None


@dataclass(frozen=True)
class BuiltRelation:
    """The physical destination of a model that ran, never SQL or row values."""

    node: str
    catalog: str
    schema: str
    identifier: str


def built_relations(target: Path, nodes: Sequence[NodeResult]) -> list[BuiltRelation]:
    manifest = mapping(read_json(target / "manifest.json"))
    names = mapping(manifest["nodes"])
    found: list[BuiltRelation] = []
    for result in nodes:
        if not result.node.startswith("model.") or result.status != "success":
            continue
        node = mapping(names[result.node])
        if mapping(node["config"])["materialized"] == "ephemeral":
            continue
        found.append(
            BuiltRelation(
                result.node,
                text(node["database"]),
                text(node["schema"]),
                text(node["alias"]),
            )
        )
    return found


def _count(value: object) -> int | None:
    return (
        value
        if isinstance(value, int) and not isinstance(value, bool) and value >= 0
        else None
    )


def node_error(message: str) -> str:
    """dbt's error about a node's SQL, on one line; for any other error, only
    its kind, since its text may quote a row."""
    plain = " ".join(COLOR.sub("", message).split())
    sql = SQL_ERROR.search(plain)
    if sql:
        return plain[sql.start() :][:ERROR_LENGTH]
    kind = ERROR_KIND.search(plain)
    named = kind.group(1) if kind else "An error"
    return f"{named} (dbt's message is in the run's log: it may quote a row)"


def results(target: Path) -> list[NodeResult]:
    """Each node's outcome from ``run_results.json``; empty when dbt wrote
    none, as when it failed before running anything."""
    path = target / "run_results.json"
    if not path.is_file():
        return []
    found: list[NodeResult] = []
    for item in sequence(mapping(read_json(path))["results"]):
        result = mapping(item)
        response = mapping(result.get("adapter_response") or {})
        found.append(
            NodeResult(
                node=str(result["unique_id"]),
                status=str(result["status"]),
                rows=_count(response.get("rows_affected")),
                failures=_count(result.get("failures")),
                error=node_error(str(result.get("message") or ""))
                if result["status"] == "error"
                else None,
            )
        )
    return found
