"""Run dbt for a Dagster job, through ``analytics-dbt``.

dbt reads the client's settings from client.yaml, writes its artifacts to a
folder the caller chooses, and runs with usage tracking off. The commands of one
run share that folder, so only the first parses the project in full; the rest
reuse its parse through dbt's partial parsing (ADR 0079). dbt does not reparse
for another command, so that first parse uses ``dbt build``'s flags
(``parse_build``). A failed or
too-long command raises with a message; dbt's output goes to the run's logs.
A failed command's message also holds the error dbt printed last, such as a
model that names a source the project lacks. Each node's result keeps dbt's
own message when it did not succeed, such as a database error or an enforced
contract's mismatched columns. That text is dbt's and the warehouse's, so it
can quote a value; a consumer shows it only to the people who may read the
models (Dipper: developers)."""

import json
import re
import shutil
import subprocess
import sys
import threading
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import IO

import dagster as dg
from analytics_client_config import (
    MIGRATION_STATUS_VARIABLE,
    ClientConfig,
    load,
    pending_migration_sources,
    raw_target_name,
    read_pending_status,
    renames_for_config,
)

from analytics_transformations.client_dbt import dbt_env, executable
from analytics_transformations.manifest_values import mapping, read_json, sequence, text

TIMEOUT_SECONDS = 3 * 60 * 60
# What dbt prints before the error that stopped it.
ERROR_START = "Encountered an error:"
COLOR = re.compile(r"\x1b\[[0-9;]*m")
ERROR_LENGTH = 2000
# Where a node's message is cut. A contract's mismatch table fits.
MESSAGE_LENGTH = 4000
# The statuses whose message says what went wrong.
UNSUCCESSFUL = frozenset({"error", "fail", "warn", "skipped"})


# The manifest ``parse_build`` wrote, before a build compiled any SQL.
PARSED_MANIFEST = "parsed-manifest.json"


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
    ]


def dbt_error(output: str) -> str:
    """The error dbt printed last, on one line, without color; empty when it
    printed none."""
    _, found, error = COLOR.sub("", output).partition(ERROR_START)
    return " ".join(error.split())[:ERROR_LENGTH] if found else ""


def _tee(args: list[str], env: Mapping[str, str], verb: str) -> tuple[str, int]:
    """Run ``args``, passing each line of output on to the run's logs as it
    comes, and return the whole output and the exit code."""
    lines: list[str] = []
    process: subprocess.Popen[str] = subprocess.Popen(
        args, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    with process:
        timer = threading.Timer(TIMEOUT_SECONDS, process.kill)
        timer.start()
        try:
            stdout: IO[str] | None = process.stdout
            for line in stdout or []:
                _ = sys.stdout.write(line)
                lines.append(line)
            returncode = process.wait()
        finally:
            timed_out = not timer.is_alive()
            timer.cancel()
    if timed_out:
        message = f"dbt {verb} ran longer than {TIMEOUT_SECONDS} seconds"
        raise RuntimeError(message)
    return "".join(lines), returncode


def run_dbt(env: Mapping[str, str], verb: str, where: Where) -> None:
    """Run ``dbt <verb>``; raise RuntimeError when it fails or runs too long.
    The artifacts, such as ``run_results.json``, stay even when it fails."""
    _ = _run(command(env, verb, where), env, verb, where)


def docs_generate(env: Mapping[str, str], where: Where) -> None:
    """Write dbt's one-page docs site, ``static_index.html``, with the
    manifest and warehouse catalog it embeds, to ``where.target``; raise as
    ``run_dbt`` does."""
    dbt, verb, *options = command(env, "docs", where)
    args = [dbt, verb, "generate", "--static", *options]
    _ = _run(args, env, "docs generate", where)


def parse_build(env: Mapping[str, str], where: Where) -> None:
    """Parse with build flags, without running hooks or opening the warehouse,
    and keep the manifest as ``PARSED_MANIFEST``: a build replaces
    ``manifest.json`` with one that holds the SQL it compiled."""
    _, _, *options = command(env, "build", where)
    args = [sys.executable, "-m", "analytics_transformations.build_manifest", *options]
    _ = _run(args, dbt_env(env), "parse", where)
    _ = shutil.copyfile(where.target / "manifest.json", where.target / PARSED_MANIFEST)


def run_operation(
    env: Mapping[str, str], macro: str, arguments: Mapping[str, object], where: Where
) -> str:
    """Run the macro ``macro`` with ``arguments`` through ``dbt
    run-operation`` and return what it printed; raise as ``run_dbt`` does.
    Its run results are removed, so they never pass for a later command's."""
    verb = "run-operation"
    args = [*command(env, verb, where), macro, "--args", json.dumps(arguments)]
    try:
        return _run(args, env, verb, where)
    finally:
        (where.target / "run_results.json").unlink(missing_ok=True)


def run_output(env: Mapping[str, str], verb: str, where: Where, *options: str) -> str:
    """Run ``dbt <verb> <options>`` and return what it printed; raise as
    ``run_dbt`` does."""
    return _run([*command(env, verb, where), *options], env, verb, where)


def _run(args: list[str], env: Mapping[str, str], verb: str, where: Where) -> str:
    run_env = {
        **env,
        "DBT_NAMESPACE": where.namespace,
        "DBT_LOG_PATH": str(where.target / "logs"),
        "DO_NOT_TRACK": "1",
    }
    output, returncode = _tee(args, run_env, verb)
    if returncode != 0:
        message = f"dbt {verb} failed with exit code {returncode}"
        error = dbt_error(output)
        raise RuntimeError(f"{message}: {error}" if error else message)
    return output


@dataclass(frozen=True)
class Unloaded:
    """The toolkit's raw tables that have not loaded yet, as dbt selectors
    such as ``source:klaviyo.events``, and the toolkit models built on them.
    ``views`` are the project's views already in the warehouse, when asked for.
    With them come ``present_tables``, its tables there, and ``loads``, the
    load mark of each source whose raw datasets keep a load log. A build
    adds ``day``, the reporting date when it read them (ADR 0086)."""

    tables: tuple[str, ...] = ()
    models: tuple[str, ...] = ()
    views: tuple[str, ...] = ()
    present_tables: tuple[str, ...] = ()
    loads: Mapping[str, str] = field(default_factory=dict[str, str])
    day: str = ""

    def exclude(self) -> list[str]:
        """dbt selectors that leave out each table's toolkit descendants,
        and nothing of the client's own."""
        return [f"{table}+,{TOOLKIT}" for table in self.tables]


# The toolkit's dbt package, as a dbt selector.
TOOLKIT = "package:analytics_toolkit"
MISSING_RAW = "analytics-missing-raw "
SKIPPED_MODEL = "analytics-skipped-model "
PENDING_MIGRATION = "analytics-pending-migration "
PRESENT_VIEW = "analytics-present-view "
PRESENT_TABLE = "analytics-present-table "
RAW_LOADED = "analytics-raw-loaded "


class PendingMigrationError(RuntimeError):
    """Raised when an enabled source still has an unmigrated legacy schema."""


def _marked(output: str, mark: str) -> tuple[str, ...]:
    found: list[str] = []
    for line in output.splitlines():
        _, marked, name = line.partition(mark)
        if marked and name.strip():
            found.append(name.strip())
    return tuple(found)


def _pending_details(lines: Sequence[str]) -> str:
    parts_list: list[str] = []
    for line in lines:
        parts = line.split()
        if len(parts) >= 3:
            parts_list.append(f"{parts[0]} ({parts[1]} -> {parts[2]})")
        else:
            parts_list.append(line)
    return ", ".join(parts_list)


def _check_pending_packages(
    env: Mapping[str, str], config: ClientConfig, migrated_sources: set[str]
) -> None:
    pending: set[str] = set()
    raw_root = env.get("DBT_RAW_ROOT", "").strip()
    if raw_root:
        root_path = Path(raw_root)
        if root_path.is_dir():
            pending.update(
                pending_migration_sources(root_path, config, environment="local")
            )
    status_path = env.get(MIGRATION_STATUS_VARIABLE, "").strip()
    if status_path:
        try:
            recorded = read_pending_status(Path(status_path))
        except ValueError as error:
            raise PendingMigrationError(str(error)) from error
        pending.update(source for source in recorded if source in migrated_sources)
    if pending:
        listed = ", ".join(sorted(pending))
        raise PendingMigrationError(
            f"Pending legacy load packages block dbt ({listed}). "
            "Complete or discard them and run raw_upgrade."
        )


def unloaded(env: Mapping[str, str], where: Where, *, views: bool = False) -> Unloaded:
    """Fail fast on unmigrated legacy schemas or pending packages, else return
    missing toolkit raw tables and, with ``views``, the views and tables
    already built and each source's load mark."""
    config = load(env)
    declared = renames_for_config(config)
    _check_pending_packages(env, config, {rename.source for rename in declared})
    renames = [
        {**asdict(rename), "new_target": raw_target_name(rename.source)}
        for rename in declared
    ]
    output = run_operation(
        env, "analytics_missing_raw_tables", {"renames": renames, "views": views}, where
    )
    pending = _marked(output, PENDING_MIGRATION)
    if pending:
        raise PendingMigrationError(
            f"Unmigrated legacy raw data blocks dbt ({_pending_details(pending)}). "
            "Run raw_upgrade or wait for raw_upgrade_after_release."
        )
    return Unloaded(
        _marked(output, MISSING_RAW),
        _marked(output, SKIPPED_MODEL),
        _marked(output, PRESENT_VIEW),
        _marked(output, PRESENT_TABLE),
        dict(line.split(" ", 1) for line in _marked(output, RAW_LOADED)),
    )


def skipped_dependents(manifest: object, skipped: Unloaded) -> list[str]:
    """Client models and tests that depend on skipped toolkit staging."""
    if not skipped.models:
        return []
    root = mapping(manifest)
    nodes = mapping(root["nodes"])
    unit_tests = mapping(root.get("unit_tests") or {})
    all_entries = {**nodes, **unit_tests}
    children: dict[str, list[str]] = {}
    for unique_id, entry in all_entries.items():
        depends_on = mapping(mapping(entry).get("depends_on") or {})
        raw_nodes = depends_on.get("nodes")
        depends = sequence(raw_nodes) if raw_nodes is not None else ()
        for parent in depends:
            children.setdefault(text(parent), []).append(unique_id)
    queue = deque(skipped.models)
    seen: set[str] = set()
    blocked: list[str] = []
    while queue:
        unique_id = queue.popleft()
        if unique_id in seen:
            continue
        seen.add(unique_id)
        if unique_id in all_entries:
            entry = mapping(all_entries[unique_id])
            if entry.get("package_name") != "analytics_toolkit":
                blocked.append(unique_id)
        queue.extend(children.get(unique_id, ()))
    return sorted(blocked)


def reject_skipped_dependents(manifest: object, skipped: Unloaded) -> None:
    """Fail before building when any client model or test reads skipped staging."""
    blocked = skipped_dependents(manifest, skipped)
    if not blocked:
        return
    tables = ", ".join(skipped.tables) or "none"
    nodes = ", ".join(blocked)
    raise RuntimeError(
        "Cannot build client models or tests that depend on skipped toolkit "
        f"staging ({tables}): {nodes}"
    )


def log_skipped(logger: dg.DagsterLogManager, skipped: Unloaded) -> None:
    """Log one warning naming every skipped toolkit raw table and model."""
    if not skipped.tables:
        return
    logger.warning(
        "Left out toolkit staging whose raw tables have not loaded yet. "
        "Tables: %s. Models: %s.",
        ", ".join(skipped.tables),
        ", ".join(skipped.models) or "none",
    )


@dataclass(frozen=True)
class Narrowing:
    """What a build selects beyond leaving out unloaded staging (ADR 0079).

    With ``select``, it builds only those nodes, compared with the build kept
    in ``state`` for ``state:`` selectors. With ``defer``, every other node a
    selected one reads comes from that build's relations."""

    select: tuple[str, ...] = ()
    state: Path | None = None
    defer: bool = False

    def options(self) -> list[str]:
        # Select each selected model's tests, whatever the project's flags
        # say, as a whole build does.
        selected = ["--select", *self.select, "--indirect-selection", "eager"]
        found = selected if self.select else []
        if self.state is not None:
            found += ["--state", str(self.state)]
        if self.defer and self.state is not None:
            # Defer to this state, whatever DBT_DEFER_STATE says.
            found += ["--defer", "--favor-state", "--defer-state", str(self.state)]
        elif self.select:
            # Read a view left in place here, whatever DBT_DEFER says.
            found += ["--no-defer"]
        return found


# A build narrowed by nothing beyond unloaded staging.
EVERYTHING = Narrowing()


def dbt_build(
    env: Mapping[str, str],
    where: Where,
    skip: Unloaded,
    narrowing: Narrowing = EVERYTHING,
) -> None:
    """Build ``where.project`` into ``where.namespace``, leaving out the
    toolkit models ``skip`` names and narrowed by ``narrowing``;
    ``where.target`` receives dbt's artifacts, ``run_results.json`` among
    them, even when the build fails."""
    excluded = skip.exclude()
    options = ["--exclude", *excluded] if excluded else []
    _ = run_output(env, "build", where, *options, *narrowing.options())


@dataclass(frozen=True)
class NodeResult:
    """How one model, test, seed or snapshot fared, with no data of its own."""

    node: str
    status: str
    # Rows the warehouse reported for the statement, where it reports them.
    rows: int | None
    # Rows a test found that break it; 0 for a passing test.
    failures: int | None
    # dbt's own words for a node that did not succeed, on one line, without
    # color, cut at MESSAGE_LENGTH; None for one that did.
    message: str | None = None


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
        status = str(result["status"])
        found.append(
            NodeResult(
                node=str(result["unique_id"]),
                status=status,
                rows=_count(response.get("rows_affected")),
                failures=_count(result.get("failures")),
                message=_message(result.get("message"))
                if status in UNSUCCESSFUL
                else None,
            )
        )
    return found


def _message(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    line = " ".join(COLOR.sub("", value).split())
    return line[:MESSAGE_LENGTH] or None


def failure_reason(error: str, nodes: Sequence[NodeResult]) -> str:
    """The failure's message, then the ID of every node that errored or
    failed, then each one's own message, so the reason says what broke and
    why without the log. The IDs come first so a reader that keeps only the
    start of a long reason still sees every node that broke."""
    failed = [node for node in nodes if node.status in ("error", "fail")]
    if not failed:
        return error
    said = [f"{node.node}: {node.message}" for node in failed if node.message]
    named = "failed: " + ", ".join(node.node for node in failed)
    return "; ".join([error, named, *said])
