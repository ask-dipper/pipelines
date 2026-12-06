"""Keep each namespace's last successful build, so later runs build less.

After ``dbt_build`` succeeds, the manifest it built from and the client
settings it rendered with are kept in ``ANALYTICS_DBT_STATE_PATH``, one folder
per namespace (ADR 0078). Two runs read them:

- A build after loads leaves in place each view that is already in the
  warehouse and that neither changed nor reads a node that changed since then.
  DuckDB, and so DuckLake, reads a view's parents when the view is read, so the
  view shows the new data. A view that reads every connection of a source is
  re-created all the same: it lists the connections that had loaded when it
  was built. Snowflake fixes a ``select *`` view's columns when it
  is created, so there every build re-creates every view.
- A check of a draft builds only the nodes the draft changes, what depends on
  them, and the toolkit staging that build left out, reading everything else
  from the namespace the build wrote.

What dbt's ``state:modified`` misses is a change of the settings that render
into SQL, such as a new named connection or another reporting time zone, and
of a project's or a package's ``vars`` and of a variable a file reads with
``env_var``. A run
whose settings, ``dbt_project.yml`` files, variables or dbt version differ from
the kept ones therefore reads no kept build, as when none is kept: it builds
everything. A build forgets the kept build before it writes,
so a failed build leaves none, and a check that a build overlapped builds
everything again. The kept files hold no secret and no row of data: the
manifest is the one dbt parsed before the build, without the SQL it compiled.
"""

import hashlib
import json
import os
import re
import shutil
import tempfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from importlib.metadata import version
from pathlib import Path
from typing import cast

from analytics_transformations.client_dbt import (
    ENABLED_SOURCES,
    REPORTING_TIME_ZONE,
    TARGET,
    dbt_env,
)
from analytics_transformations.dbt_runs import (
    EVERYTHING,
    PARSED_MANIFEST,
    Narrowing,
    Unloaded,
    Where,
    run_output,
)
from analytics_transformations.manifest_values import (
    mapping,
    read_json,
    sequence,
    text,
)

STATE_VARIABLE = "ANALYTICS_DBT_STATE_PATH"
MANIFEST = "manifest.json"
# The files that hold a project's vars, which dbt does not compare.
PROJECT_FILES = ("dbt_project.yml", "vars.yml")
# Each ``env_var`` call in a project's files, and the name it reads when that
# is the whole of a literal, quoted as in SQL or in a YAML string. A name that
# is not a literal cannot be compared.
ENV_VAR = re.compile(r"""\benv_var\s*\(\s*(?:(''|""|'|")(\w+)\1\s*(?=[,)]))?""")
RENDERED_FILES = (".sql", ".yml", ".yaml", ".py")
# The profile names the warehouse, which RENDERING covers, and its secrets;
# dbt keeps variables with this prefix out of everything but the profile.
UNREAD_FILES = ("profiles.yml",)
SECRET_PREFIX = "DBT_ENV_SECRET_"
NAMESPACE = "DBT_NAMESPACE"
UNCOMPARABLE = "uncomparable"
SKIPPED_FOLDERS = frozenset({"target", "logs"})
BUILD = "build.json"
# What a check selects beside the toolkit staging the kept build left out.
CHANGED = "state:modified+"
CHECKED_TYPES = ("model", "seed", "snapshot", "test", "unit_test", "function")
# The nodes a build writes a relation or function for, unless ephemeral.
RELATION_TYPES = ("model", "seed", "snapshot", "function")
# What a build after loads selects whole, beside models.
NODE_TYPES = ("seed", "snapshot", "test", "unit_test", "function")
TOOLKIT_PACKAGE = "analytics_toolkit"
UNION_CONNECTIONS = f"macro.{TOOLKIT_PACKAGE}.union_connections"
# The variables, beside the project's files, that change what dbt renders or
# where a relation is. DBT_NAMESPACE is left out: a check reads a build kept
# in another namespace.
RENDERING = (
    ENABLED_SOURCES,
    REPORTING_TIME_ZONE,
    TARGET,
    "ANALYTICS_TOOLKIT_DBT",
    "DBT_RAW_ROOT",
    "DUCKDB_PATH",
    "DUCKLAKE_CATALOG_HOST",
    "DUCKLAKE_CATALOG_PORT",
    "DUCKLAKE_CATALOG_DATABASE",
    "DUCKLAKE_DATA_PATH",
    "SNOWFLAKE_ACCOUNT",
    "SNOWFLAKE_DATABASE",
    "SNOWFLAKE_SCHEMA",
)


@dataclass(frozen=True)
class KeptBuild:
    """A copy of the last successful build's manifest, for dbt's ``--state``,
    and the toolkit models that build left out."""

    folder: Path
    skipped: tuple[str, ...]
    invocation: str = ""


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.is_file() else ""


def _files(folder: Path) -> Iterable[tuple[str, Path]]:
    """Each file under ``folder`` by its path from ``folder``, installed and
    linked packages included, artifact and hidden folders aside."""
    seen: set[str] = set()
    for root, folders, files in os.walk(folder, followlinks=True):
        real = os.path.realpath(root)
        if real in seen:
            folders[:] = []
            continue
        seen.add(real)
        folders[:] = [
            name
            for name in folders
            if name not in SKIPPED_FOLDERS and not name.startswith(".")
        ]
        for name in files:
            path = Path(root) / name
            yield path.relative_to(folder).as_posix(), path


def _project_files(files: Mapping[str, Path]) -> str:
    """A digest of each ``PROJECT_FILES`` file of the projects and packages."""
    found = sorted(
        (key, _digest(path))
        for key, path in files.items()
        if path.name in PROJECT_FILES
    )
    return hashlib.sha256(json.dumps(found).encode()).hexdigest()


def _variables_read(
    env: Mapping[str, str], files: Mapping[str, Path], toolkit: Path
) -> str:
    """A digest of each variable ``files`` read with ``env_var`` and its value
    in ``env``, DBT_NAMESPACE aside, or ``UNCOMPARABLE`` when a call names its
    variable other than literally or a file outside ``toolkit`` reads
    DBT_NAMESPACE: only the toolkit's schema naming may tell a check's
    namespace from the one it reads. A file can read a variable while dbt
    parses or while it builds, so the files are read rather than what dbt
    noted while parsing."""
    names: set[str] = set()
    for path in files.values():
        if not path.name.endswith(RENDERED_FILES) or path.name in UNREAD_FILES:
            continue
        read = _names(path)
        if read is None or (NAMESPACE in read and not _within(path, toolkit)):
            return UNCOMPARABLE
        names |= read
    names -= {NAMESPACE}
    read = sorted(
        (name, env.get(name)) for name in names if not name.startswith(SECRET_PREFIX)
    )
    return hashlib.sha256(json.dumps(read).encode()).hexdigest()


def _names(path: Path) -> set[str] | None:
    """The variables ``path`` reads with ``env_var``; None when a call names
    one other than literally."""
    names: set[str] = set()
    for match in ENV_VAR.finditer(path.read_text(errors="replace")):
        if match.group(2) is None:
            return None
        names.add(match.group(2))
    return names


def _within(path: Path, folder: Path) -> bool:
    return Path(os.path.realpath(path)).is_relative_to(os.path.realpath(folder))


def settings(env: Mapping[str, str], where: Where) -> dict[str, str]:
    """What renders ``where.project`` besides what dbt compares: the client
    settings ``analytics-dbt`` generates, the warehouse and raw files the
    profile and sources name, the profile, the dbt version, the
    ``dbt_project.yml`` and
    ``vars.yml`` of the project, the toolkit and each package, whose ``vars``
    dbt does not compare, and the variables their files read with
    ``env_var``. Files and variables are kept as digests, so none is a
    secret."""
    generated = dbt_env(env)
    project = where.project
    toolkit = Path(generated.get("ANALYTICS_TOOLKIT_DBT", "") or project)
    profiles = Path(generated.get("DBT_PROFILES_DIR", "") or project)
    files = {
        f"{label}/{name}": path
        for label, folder in (("project", project), ("toolkit", toolkit))
        for name, path in _files(folder)
    }
    return {
        **{name: generated.get(name, "") for name in RENDERING},
        "dbt": version("dbt-core"),
        "profile": _digest(profiles / "profiles.yml"),
        "project_files": _project_files(files),
        "env_var": _variables_read(generated, files, toolkit),
    }


def _folder(env: Mapping[str, str], namespace: str) -> Path | None:
    root = env.get(STATE_VARIABLE, "").strip()
    return Path(root) / namespace if root else None


def _invocation(manifest: Path) -> str:
    return text(mapping(mapping(read_json(manifest))["metadata"])["invocation_id"])


def _replace(source: Path, destination: Path) -> None:
    """Copy ``source`` over ``destination`` in one step for any reader."""
    with tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as file:
        temporary = Path(file.name)
    _ = shutil.copyfile(source, temporary)
    os.replace(temporary, destination)


def _unbuilt(manifest: object, done: Iterable[str]) -> list[str]:
    """The relations of ``manifest`` that are not in ``done``."""
    root = mapping(manifest)
    nodes = {**mapping(root["nodes"]), **mapping(root["functions"])}
    return sorted(
        id_
        for id_, node in nodes.items()
        if mapping(node)["resource_type"] in RELATION_TYPES
        and mapping(mapping(node)["config"]).get("materialized") != "ephemeral"
        and id_ not in done
    )


def keep(
    env: Mapping[str, str], where: Where, skipped: Unloaded, done: Iterable[str]
) -> None:
    """Keep the build in ``where.target`` as ``where.namespace``'s last
    successful one, unless a default selector chose what it built or a
    relation is neither in ``done``, what it built or left in place, nor in
    ``skipped``, as when a dbt setting left it out. Its manifest is the one
    ``parse_build`` kept, without the SQL dbt compiled, which can hold what a
    query returned."""
    folder = _folder(env, where.namespace)
    parsed = where.target / PARSED_MANIFEST
    manifest = read_json(parsed)
    if folder is None or not narrowable(manifest):
        return
    if _unbuilt(manifest, {*done, *skipped.models}):
        return
    folder.mkdir(parents=True, exist_ok=True)
    built = {
        "invocation": _invocation(parsed),
        "settings": settings(env, where),
        "skipped_models": list(skipped.models),
    }
    _replace(parsed, folder / MANIFEST)
    record = where.target / BUILD
    _ = record.write_text(json.dumps(built))
    _replace(record, folder / BUILD)


def forget(env: Mapping[str, str], namespace: str) -> None:
    """Keep no build for ``namespace``, before a build writes to it."""
    folder = _folder(env, namespace)
    if folder is not None:
        (folder / BUILD).unlink(missing_ok=True)


def _kept(folder: Path) -> Mapping[str, object] | None:
    try:
        return mapping(read_json(folder / BUILD))
    except FileNotFoundError:
        return None


def last_build(
    env: Mapping[str, str], where: Where, namespace: str
) -> KeptBuild | None:
    """Copy ``namespace``'s kept build into ``where.target``; None when none
    is kept, when it rendered ``where.project`` with other settings, or when it
    is being replaced."""
    folder = _folder(env, namespace)
    built = None if folder is None else _kept(folder)
    if folder is None or built is None:
        return None
    into = where.target / "state"
    into.mkdir(parents=True, exist_ok=True)
    _ = shutil.copyfile(folder / MANIFEST, into / MANIFEST)
    invocation = _invocation(into / MANIFEST)
    if built["invocation"] != invocation:
        return None
    now = settings(env, where)
    if built["settings"] != now or now["env_var"] == UNCOMPARABLE:
        return None
    skipped = tuple(map(text, sequence(built["skipped_models"])))
    return KeptBuild(into, skipped, invocation)


def still_kept(env: Mapping[str, str], namespace: str, kept: KeptBuild) -> bool:
    """Whether ``namespace`` still keeps ``kept``: no build has written to it
    since ``kept`` was read."""
    folder = _folder(env, namespace)
    built = None if folder is None else _kept(folder)
    return built is not None and built["invocation"] == kept.invocation


def _listed(output: str) -> list[str]:
    """The node IDs ``dbt ls --output json`` printed, one object a line."""
    lines = [line for line in output.splitlines() if line.startswith("{")]
    return [text(mapping(_json(line))["unique_id"]) for line in lines]


def _json(line: str) -> object:
    return cast(object, json.loads(line))


def changed(
    env: Mapping[str, str], where: Where, kept: KeptBuild, skipped: Unloaded
) -> list[str]:
    """Parse the project and list the nodes a check builds that changed since
    ``kept`` or depend on one that did, but for those ``skipped`` leaves out."""
    options = ["--quiet", "--log-format", "text", "--select", CHANGED]
    options += ["--state", str(kept.folder)]
    excluded = skipped.exclude()
    options += ["--exclude", *excluded] if excluded else []
    listed = ["--resource-type", *CHECKED_TYPES, "--output", "json"]
    keys = ["--output-keys", "unique_id"]
    return _listed(run_output(env, "ls", where, *options, *listed, *keys))


def _nodes(manifest: object) -> dict[str, object]:
    return mapping(mapping(manifest)["nodes"])


def _selector(node: object) -> str:
    """A selector for exactly this node: its fully qualified name."""
    return "fqn:" + ".".join(map(text, sequence(mapping(node)["fqn"])))


def _reads_connections(node: object) -> bool:
    """Whether a node reads every connection of a source. Its SQL lists the
    connections whose raw tables were there when it was built, so a
    connection's first load changes it."""
    depends_on = mapping(mapping(node).get("depends_on") or {})
    return UNION_CONNECTIONS in sequence(depends_on.get("macros") or [])


def _is_view(node: object) -> bool:
    """A toolkit view whose SQL depends on the project's files alone. A
    client's view may render its SQL from the warehouse, as with
    ``run_query``, so only the toolkit's, whose macros are known, qualify."""
    entry = mapping(node)
    config = mapping(entry["config"])
    view = entry["resource_type"] == "model" and config["materialized"] == "view"
    ours = entry.get("package_name") == TOOLKIT_PACKAGE
    return view and ours and not _reads_connections(entry)


def narrowable(manifest: object) -> bool:
    """Whether a build may select nodes itself: not when the project names a
    default selector, which a selection would replace."""
    selectors = mapping(mapping(manifest).get("selectors") or {})
    return not any(mapping(found).get("default") for found in selectors.values())


def seeds_compared(manifest: object) -> bool:
    """Whether dbt compares every seed's contents: it compares a seed over
    1 MiB by its path alone."""
    seeds = (
        node
        for node in _nodes(manifest).values()
        if mapping(node)["resource_type"] == "seed"
    )
    return all(mapping(mapping(seed)["checksum"])["name"] != "path" for seed in seeds)


def _between(manifest: object, modified: Iterable[str]) -> set[str]:
    """The nodes from a node that reads every connection of a source to one
    in ``modified``. A deferred relation on that path may predate a
    connection's first load."""
    nodes = _nodes(manifest)
    parents = mapping(mapping(manifest).get("parent_map") or {})
    reaches: dict[str, bool] = {}

    def reads(id_: str) -> bool:
        if id_ not in reaches:
            reaches[id_] = False
            above = map(text, sequence(parents.get(id_) or []))
            node = nodes.get(id_)
            here = node is not None and _reads_connections(node)
            reaches[id_] = here or any(reads(parent) for parent in above)
        return reaches[id_]

    queue = list(modified)
    seen: set[str] = set()
    while queue:
        id_ = queue.pop()
        if id_ not in seen:
            seen.add(id_)
            queue += map(text, sequence(parents.get(id_) or []))
    return {id_ for id_ in seen - set(modified) if id_ in nodes and reads(id_)}


def _tested(manifest: object, unit_tests: Iterable[str] | None = None) -> set[str]:
    """The models that ``unit_tests``, or every unit test, test. dbt runs a
    unit test only when it builds the test's model."""
    found = mapping(mapping(manifest).get("unit_tests") or {})
    wanted = found.keys() if unit_tests is None else set(unit_tests) & found.keys()
    return {
        text(node)
        for id_ in wanted
        for node in sequence(mapping(mapping(found[id_])["depends_on"])["nodes"])
    }


@dataclass(frozen=True)
class AfterLoads:
    """A build after loads: what it selects, and the views it leaves in place
    unless they changed since the kept build."""

    narrowing: Narrowing
    views: tuple[str, ...] = ()


def unchanged_views(manifest: object, kept: KeptBuild, skipped: Unloaded) -> AfterLoads:
    """Select everything but the views in the warehouse that the kept build
    built, on a warehouse that binds a view when it is read; of those, select
    the ones that changed since or read a node that did (``state:modified+``).
    A view a unit test tests is selected, so the test runs."""
    metadata = mapping(mapping(manifest)["metadata"])
    if metadata.get("adapter_type") != "duckdb":
        return AfterLoads(EVERYTHING)
    nodes = _nodes(manifest)
    left = set(skipped.views) - set(skipped.models) - set(kept.skipped)
    left -= _tested(manifest)
    views = sorted(id_ for id_ in left if id_ in nodes and _is_view(nodes[id_]))
    if not views:
        return AfterLoads(EVERYTHING)
    models = sorted(
        id_
        for id_, node in nodes.items()
        if mapping(node)["resource_type"] == "model" and id_ not in views
    )
    selectors = (
        CHANGED,
        *(f"resource_type:{kind}" for kind in NODE_TYPES),
        *(_selector(nodes[id_]) for id_ in models),
    )
    return AfterLoads(Narrowing(select=selectors, state=kept.folder), tuple(views))


def draft_changes(
    manifest: object, kept: KeptBuild, skipped: Unloaded, modified: Iterable[str]
) -> Narrowing:
    """Build what a draft changes, what depends on it, the models whose
    ``modified`` unit tests changed, each node from one that reads every
    connection of a source to a modified one, and the toolkit staging the kept
    build left out that has loaded since; read the rest from the kept build's
    namespace."""
    nodes = _nodes(manifest)
    loaded = set(kept.skipped) - set(skipped.models)
    loaded |= _tested(manifest, modified) | _between(manifest, modified)
    restored = sorted(id_ for id_ in loaded if id_ in nodes)
    selectors = (CHANGED, *(_selector(nodes[id_]) for id_ in restored))
    return Narrowing(select=selectors, state=kept.folder, defer=True)
