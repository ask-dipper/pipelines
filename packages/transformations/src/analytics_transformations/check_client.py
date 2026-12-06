"""Check a client's dbt project offline: ``analytics-check-client``.

A client repository runs this in its transformations image, which provides the
toolkit package (``ANALYTICS_TOOLKIT_DBT``), the dbt targets
(``DBT_PROFILES_DIR``) and the client's dbt project (``DBT_PROJECT_DIR``). It
needs no credentials or network. It stops at the first failure:

1. Load ``client.yaml`` (``ANALYTICS_CLIENT_CONFIG``).
2. Copy the client's dbt project to a scratch directory, so the checkout stays
   untouched, and run ``dbt deps``, which installs the toolkit package.
3. ``dbt parse`` and the manifest checks, which govern the client's nodes and
   the toolkit nodes its sources enable.
4. ``dbt build`` on a scratch local DuckDB target. Each enabled source reads
   an empty table with the columns and types its declaration names, so the
   build checks SQL, contracts and tests without data; dbt unit tests in the
   client project check its logic.
5. Check that each compiled model reads only what its ``ref()`` and
   ``source()`` calls declare (``compiled_reads``).

These are the steps of ``dbt_check``, which a tool such as Dipper runs on a
draft before it publishes, so a published model passes this check too. SQL
style is the client's own: the toolkit lints only its own models.

dbt runs through ``analytics-dbt``, so it sees the client's settings.
"""

import os
import shutil
import subprocess
import sys
import tempfile
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path

import duckdb
from analytics_client_config import ConfigError, raw_dataset_name

from analytics_transformations.client_dbt import ENABLED_SOURCES, dbt_env, executable
from analytics_transformations.manifest_checks import check_compiled, check_manifest
from analytics_transformations.manifest_values import mapping, read_json, text

NAMESPACE = "client_check"


class CheckFailed(Exception):
    """A check step failed; the message says which and why."""


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def create_raw(
    manifest: object,
    *,
    warehouse: Path,
    raw_root: Path,
    enabled: Sequence[str] = (),
) -> None:
    """Create every source in ``manifest`` as an empty table of its declared columns.

    A source in the warehouse's own database is created there. A source in
    database ``raw_<name>`` is created in ``<name>/local/<name>.duckdb`` under
    ``raw_root``, the file its loader writes, which ``attach_raw_files()``
    attaches under that database name. A source marked ``meta.connections``
    (ADR 0067) is created once for each of its connections in ``enabled``, the
    ``ANALYTICS_ENABLED_SOURCES`` entries: ``<source>.<name>`` in
    ``raw_<source>_<name>``, in that dataset's file.
    """
    tables: defaultdict[Path, list[str]] = defaultdict(list)
    for unique_id, value in mapping(mapping(manifest).get("sources")).items():
        source = mapping(value)
        name = unique_id.split(".", 2)[-1]
        columns = ", ".join(_declared_columns(name, source))
        identifier = _quote(text(source.get("identifier")))
        locations = (
            _connection_locations(source, raw_root, enabled)
            if mapping(source.get("meta", {})).get("connections")
            else [_location(name, source, warehouse, raw_root)]
        )
        for path, dataset in locations:
            schema = _quote(dataset)
            tables[path] += [
                f"create schema if not exists {schema}",
                f"create table {schema}.{identifier} ({columns})",
            ]
    for path, statements in tables.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with duckdb.connect(str(path)) as db:
                for statement in statements:
                    _ = db.execute(statement)
        except duckdb.Error as error:
            raise CheckFailed(f"Cannot create raw tables in {path}: {error}") from None


def _declared_columns(name: str, source: Mapping[str, object]) -> list[str]:
    columns: list[str] = []
    for column, declaration in mapping(source.get("columns", {})).items():
        data_type = mapping(declaration).get("data_type")
        if not isinstance(data_type, str) or not data_type.strip():
            raise CheckFailed(
                f"Source {name}: column {column} declares no data_type, "
                "which the empty raw table needs"
            )
        columns.append(f"{_quote(column)} {data_type}")
    if not columns:
        raise CheckFailed(f"Source {name} declares no columns")
    return columns


def _raw_file(raw_root: Path, dataset: str) -> Path:
    """The file under ``raw_root`` that the loader of ``dataset``,
    raw_<name>, writes: <name>/local/<name>.duckdb."""
    name = dataset.removeprefix("raw_")
    return raw_root / name / "local" / f"{name}.duckdb"


def _connection_locations(
    source: Mapping[str, object], raw_root: Path, enabled: Sequence[str]
) -> list[tuple[Path, str]]:
    """Where each enabled connection of a source marked meta.connections
    loads: its dataset, raw_<source>_<name>, in that dataset's raw file."""
    prefix = f"{text(source.get('source_name'))}."
    datasets = [
        raw_dataset_name(entry)
        for entry in enabled
        if entry.startswith(prefix) and entry != prefix
    ]
    return [(_raw_file(raw_root, dataset), dataset) for dataset in datasets]


def _location(
    name: str, source: Mapping[str, object], warehouse: Path, raw_root: Path
) -> tuple[Path, str]:
    """The file and schema source ``name``'s empty table belongs in."""
    schema = text(source.get("schema"))
    database = text(source.get("database"))
    if database == warehouse.stem:
        return (warehouse, schema)
    if not database.startswith("raw_"):
        raise CheckFailed(
            f"Source {name} reads database {database}, which names no raw "
            "dataset: name it raw_<name>, the dataset its loader writes"
        )
    return (_raw_file(raw_root, database), schema)


def _variable(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "")
    if not value:
        raise CheckFailed(f"Set {name}; the transformations image provides it")
    return value


def _run(command: list[str], env: Mapping[str, str], step: str) -> None:
    # Output goes to the console, so the failure's details precede the message.
    result = subprocess.run(command, env=env, check=False)
    if result.returncode:
        raise CheckFailed(f"{step} failed (exit {result.returncode}); see above")


def check_client(env: Mapping[str, str], work: Path) -> None:
    """Check the client project at ``DBT_PROJECT_DIR``, using ``work`` as scratch.

    Raises ``CheckFailed`` at the first failed step.
    """
    # The check builds local DuckDB files, whatever the runtime environment.
    env = {**env, "ANALYTICS_ENVIRONMENT": "ci"}
    try:
        enabled = dbt_env(env)[ENABLED_SOURCES].split(",")
    except ConfigError as error:
        raise CheckFailed(f"Client configuration: {error}") from None
    source = Path(_variable(env, "DBT_PROJECT_DIR"))
    _ = _variable(env, "DBT_PROFILES_DIR")
    _ = _variable(env, "ANALYTICS_TOOLKIT_DBT")
    project = work / "project"
    target = work / "target"
    _ = shutil.copytree(
        source,
        project,
        ignore=lambda folder, names: (
            {"target", "dbt_packages", "logs"} & set(names)
            if Path(folder) == source
            else set()
        ),
    )
    scratch = {
        **env,
        "DBT_PROJECT_DIR": str(project),
        "DBT_NAMESPACE": NAMESPACE,
        "DUCKDB_PATH": str(work / "warehouse.duckdb"),
        "DBT_RAW_ROOT": str(work / "raw"),
        "DBT_TARGET_PATH": str(target),
        "DBT_LOG_PATH": str(work / "logs"),
    }
    dbt = [executable("analytics-dbt")]
    _run([*dbt, "deps", "--project-dir", str(project)], scratch, "dbt deps")
    _run([*dbt, "parse", "--project-dir", str(project)], scratch, "dbt parse")
    manifest = read_json(target / "manifest.json")
    try:
        check_manifest(manifest, namespace=NAMESPACE)
    except ValueError as error:
        raise CheckFailed(f"The manifest checks failed: {error}") from None
    create_raw(
        manifest,
        warehouse=work / "warehouse.duckdb",
        raw_root=work / "raw",
        enabled=enabled,
    )
    _run([*dbt, "build", "--project-dir", str(project)], scratch, "dbt build")
    try:
        check_compiled(read_json(target / "manifest.json"))
    except ValueError as error:
        raise CheckFailed(f"The compiled SQL checks failed: {error}") from None


def main() -> None:
    """The ``analytics-check-client`` console script."""
    try:
        with tempfile.TemporaryDirectory(prefix="client-check-") as work:
            check_client(os.environ, Path(work))
    except CheckFailed as error:
        print(f"analytics-check-client: {error}", file=sys.stderr)
        raise SystemExit(1) from None
    print("analytics-check-client: the client project passed every check")
