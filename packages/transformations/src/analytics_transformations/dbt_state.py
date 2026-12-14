"""Keep each namespace's last successful build, so later runs build less.

After ``dbt_build`` succeeds, the manifest it built from and the client
settings it rendered with are kept in ``ANALYTICS_DBT_STATE_PATH``, one folder
per namespace (ADR 0079). Two runs read them:

- A build after loads leaves in place each view that is already in the
  warehouse and that neither changed nor reads a node that changed since then.
  DuckDB, and so DuckLake, reads a view's parents when the view is read, so the
  view shows the new data. A view that reads every connection of a source is
  re-created all the same: it lists the connections that had loaded when it
  was built. Snowflake fixes a ``select *`` view's columns when it
  is created, so there every build re-creates every view.
- A build the sensor starts after loads also leaves in place each table none
  of whose raw datasets has a new load since then, on any warehouse, when
  the kept build is of the same day, and runs the affected data tests
  (``dbt_after_loads``, ADR 0086, ADR 0093).
- A check of a draft builds only the nodes the draft changes, what depends on
  them, and the toolkit staging that build left out, reading everything else
  from the namespace the build wrote.

A run whose settings (``dbt_settings``) differ from the kept ones reads no
kept build, as when none is kept: it builds everything. A build forgets the
kept build before it writes, so a failed build leaves none, and a check that
a build overlapped builds everything again. The kept files hold no secret and
no row of data: the manifest is the one dbt parsed before the build, without
the SQL it compiled.
"""

import json
import os
import shutil
import tempfile
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfo

from analytics_client_config import load

from analytics_transformations.dbt_runs import (
    PARSED_MANIFEST,
    Narrowing,
    Unloaded,
    Where,
    run_output,
)
from analytics_transformations.dbt_settings import comparable, settings
from analytics_transformations.manifest_values import (
    mapping,
    read_json,
    sequence,
    text,
)

STATE_VARIABLE = "ANALYTICS_DBT_STATE_PATH"
MANIFEST = "manifest.json"
BUILD = "build.json"
# What a check selects beside the toolkit staging the kept build left out.
CHANGED = "state:modified+"
CHECKED_TYPES = ("model", "seed", "snapshot", "test", "unit_test", "function")
# The nodes a build writes a relation or function for, unless ephemeral.
RELATION_TYPES = ("model", "seed", "snapshot", "function")
# Resource types selected beside models before narrowing tests after loads.
NODE_TYPES = ("seed", "snapshot", "test", "unit_test", "function")
TOOLKIT_PACKAGE = "analytics_toolkit"
UNION_CONNECTIONS = f"macro.{TOOLKIT_PACKAGE}.union_connections"
# What starts each of the toolkit's own hooks, which a kept view needs no
# rerun of: one checks its config, the other comments it.
TOOLKIT_HOOK = "{# toolkit hook #}"


@dataclass(frozen=True)
class KeptBuild:
    """A copy of the last successful build's manifest, for dbt's ``--state``,
    the toolkit models that build left out, and what dbt does not compare:
    the nodes each node read and its tags, and each macro's SQL. ``loads``
    is the load mark that build read for each source, ``day`` the date
    in the reporting time zone when it read them, and ``unit_tests`` what
    each of its unit tests said (ADR 0086). Only a build in the same namespace
    compares where data tests write their failures (ADR 0093)."""

    folder: Path
    skipped: tuple[str, ...]
    invocation: str = ""
    uncompared: Mapping[str, list[str]] = field(default_factory=dict[str, list[str]])
    macros: Mapping[str, object] = field(default_factory=dict[str, object])
    loads: Mapping[str, str] = field(default_factory=dict[str, str])
    day: str = ""
    unit_tests: Mapping[str, object] = field(default_factory=dict[str, object])
    failure_tables: Mapping[str, str] = field(default_factory=dict[str, str])


def _folder(env: Mapping[str, str], namespace: str) -> Path | None:
    root = env.get(STATE_VARIABLE, "").strip()
    return Path(root) / namespace if root else None


def _invocation(manifest: object) -> str:
    return text(mapping(mapping(manifest)["metadata"])["invocation_id"])


def today(env: Mapping[str, str]) -> str:
    """Today's date in the client's reporting time zone."""
    return datetime.now(ZoneInfo(load(env).reporting_time_zone)).date().isoformat()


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
        "invocation": _invocation(read_json(parsed)),
        "settings": settings(env, where),
        "skipped_models": list(skipped.models),
        "loads": dict(skipped.loads),
        # When the build read the marks: one that ends on the next day is
        # still that day's, so the next day's first build builds every table.
        "day": skipped.day,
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
    try:
        _ = shutil.copyfile(folder / MANIFEST, into / MANIFEST)
    except FileNotFoundError:
        return None
    manifest = read_json(into / MANIFEST)
    invocation = _invocation(manifest)
    if built["invocation"] != invocation:
        return None
    now = settings(env, where)
    if built["settings"] != now or not comparable(now):
        return None
    skipped = tuple(map(text, sequence(built["skipped_models"])))
    uncompared, macros = _uncompared(manifest), _macro_sql(manifest)
    # A build kept before ADR 0086 has neither: it leaves no table in place.
    marks = mapping(built.get("loads") or {})
    loads = {id_: text(mark) for id_, mark in marks.items()}
    day = str(built.get("day") or "")
    unit_tests = _unit_tests(manifest)
    return KeptBuild(
        into,
        skipped,
        invocation,
        uncompared,
        macros,
        loads,
        day,
        unit_tests,
        failure_tables(manifest),
    )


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
    options += ["--indirect-selection", "eager"]
    options += ["--state", str(kept.folder)]
    excluded = skipped.exclude()
    options += ["--exclude", *excluded] if excluded else []
    listed = ["--resource-type", *CHECKED_TYPES, "--output", "json"]
    keys = ["--output-keys", "unique_id"]
    return _listed(run_output(env, "ls", where, *options, *listed, *keys))


def _nodes(manifest: object) -> dict[str, object]:
    return mapping(mapping(manifest)["nodes"])


def selector(node: object) -> str:
    """A selector for exactly this node: its fully qualified name."""
    return "fqn:" + ".".join(map(text, sequence(mapping(node)["fqn"])))


def _uncompared(manifest: object) -> dict[str, list[str]]:
    """What dbt's ``state:modified`` does not compare of each node: the nodes
    it reads and its tags, which its SQL can read."""
    return {
        id_: [*depends_on(node, "nodes"), *(f"tag:{tag}" for tag in _tags(node))]
        for id_, node in _nodes(manifest).items()
    }


def failure_tables(manifest: object) -> dict[str, str]:
    """Generic tests omit their failure relation from dbt's state comparison."""
    return {
        id_: text(mapping(node)["relation_name"])
        for id_, node in _nodes(manifest).items()
        if id_.startswith("test.") and mapping(node).get("relation_name")
    }


def _tags(node: object) -> list[str]:
    return sorted(map(text, sequence(mapping(node).get("tags") or [])))


def moved(manifest: object, kept: KeptBuild) -> set[str]:
    """The nodes whose ``ref`` or ``source`` now resolves to another node than
    in ``kept``, as when a draft removes a model that shadowed a package's,
    or whose tags changed: dbt's ``state:modified`` compares neither."""
    now = _uncompared(manifest)
    before = kept.uncompared
    return {id_ for id_, found in now.items() if before.get(id_, found) != found}


def descendants(manifest: object, ids: Iterable[str]) -> set[str]:
    """``ids`` and every node that depends on one of them."""
    children = mapping(mapping(manifest).get("child_map") or {})
    queue, seen = list(ids), set[str]()
    while queue:
        id_ = queue.pop()
        if id_ not in seen:
            seen.add(id_)
            queue += map(text, sequence(children.get(id_) or []))
    return seen


def depends_on(node: object, kind: str) -> list[str]:
    depends_on = mapping(mapping(node).get("depends_on") or {})
    return list(map(text, sequence(depends_on.get(kind) or [])))


def calling(manifest: object, *called: str) -> set[str]:
    """``called`` and the macros that call one, directly or through another."""
    macros = mapping(mapping(manifest).get("macros") or {})
    found = set(called)
    grew = True
    while grew:
        more = {
            id_
            for id_, macro in macros.items()
            if found & set(depends_on(macro, "macros"))
        }
        grew = bool(more - found)
        found |= more
    return found


def reads_connections(node: object, readers: set[str]) -> bool:
    """Whether a node reads every connection of a source, through one of
    ``readers``. Its SQL lists the connections whose raw tables were there
    when it was built, so a connection's first load changes it."""
    return bool(readers & set(depends_on(node, "macros")))


def toolkit_hooks(config: Mapping[str, object]) -> bool:
    """Whether a node runs only the toolkit's hooks: a hook a client adds
    runs on each build, so a view with one is re-created."""
    hooks = [
        hook
        for kind in ("pre-hook", "post-hook")
        for hook in sequence(config.get(kind) or [])
    ]
    return all(text(mapping(hook)["sql"]).startswith(TOOLKIT_HOOK) for hook in hooks)


def same_macros(manifest: object, kept: KeptBuild) -> bool:
    """Whether every macro is as in ``kept``. A model may call a macro only
    while it builds, which dbt does not note, so a changed macro may change a
    model ``state:modified`` does not select."""
    return _macro_sql(manifest) == kept.macros


def _macro_sql(manifest: object) -> dict[str, object]:
    listed = mapping(mapping(manifest).get("macros") or {})
    return {id_: mapping(macro).get("macro_sql") for id_, macro in listed.items()}


def narrowable(manifest: object) -> bool:
    """Whether a build may select nodes itself: not when the project names a
    default selector, which a selection would replace, has a versioned model
    with an enforced contract, whose breaking change fails dbt's
    ``state:modified`` though a whole build would pass, or reads the run's
    results in an ``on-run-end`` hook."""
    selectors = mapping(mapping(manifest).get("selectors") or {})
    default = any(mapping(found).get("default") for found in selectors.values())
    nodes = _nodes(manifest).values()
    return (
        not default
        and not any(map(_versioned_contract, nodes))
        and not any(map(_reads_results, nodes))
    )


def _reads_results(node: object) -> bool:
    """Whether a node is an ``on-run-end`` hook outside the toolkit, which
    can read each node's result, and so sees fewer in a narrowed run."""
    entry = mapping(node)
    hook = entry["resource_type"] == "operation" and "on-run-end" in text(entry["name"])
    return hook and entry.get("package_name") != TOOLKIT_PACKAGE


def _versioned_contract(node: object) -> bool:
    entry = mapping(node)
    contract = mapping(mapping(entry.get("config") or {}).get("contract") or {})
    return entry.get("version") is not None and contract.get("enforced") is True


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
    readers = calling(manifest, UNION_CONNECTIONS)
    reaches: dict[str, bool] = {}

    def reads(id_: str) -> bool:
        if id_ not in reaches:
            reaches[id_] = False
            above = map(text, sequence(parents.get(id_) or []))
            node = nodes.get(id_)
            here = node is not None and reads_connections(node, readers)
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


def tested(manifest: object, unit_tests: Iterable[str] | None = None) -> set[str]:
    """The models that ``unit_tests``, or every unit test, test. dbt runs a
    unit test only when it builds the test's model."""
    found = mapping(mapping(manifest).get("unit_tests") or {})
    wanted = found.keys() if unit_tests is None else set(unit_tests) & found.keys()
    return {
        text(node)
        for id_ in wanted
        for node in sequence(mapping(mapping(found[id_])["depends_on"])["nodes"])
    }


def _unit_tests(manifest: object) -> dict[str, object]:
    """What each unit test says, without when dbt parsed it."""
    found = mapping(mapping(manifest).get("unit_tests") or {})
    return {
        id_: {key: value for key, value in mapping(test).items() if key != "created_at"}
        for id_, test in found.items()
    }


def changed_unit_tests(manifest: object, kept: KeptBuild) -> set[str]:
    """The unit tests that are new or say something else than in ``kept``."""
    before = kept.unit_tests
    return {
        id_ for id_, test in _unit_tests(manifest).items() if before.get(id_) != test
    }


def draft_changes(
    manifest: object, kept: KeptBuild, skipped: Unloaded, modified: Iterable[str]
) -> Narrowing:
    """Build what a draft changes, what depends on it, the models whose
    ``modified`` unit tests changed, each node from one that reads every
    connection of a source to a modified one, the toolkit staging the kept
    build left out that has loaded since, each node that reads another node
    than in the kept build and what depends on it, and every function, which
    a check writes where the next one reads it; read the rest from the kept
    build's namespace."""
    nodes = _nodes(manifest)
    other = sorted(moved(manifest, kept))
    built = {*modified, *descendants(manifest, other)}
    loaded = set(kept.skipped) - set(skipped.models)
    loaded |= tested(manifest, modified) | _between(manifest, built)
    restored = sorted(id_ for id_ in loaded if id_ in nodes)
    selectors = (
        CHANGED,
        "resource_type:function",
        *(selector(nodes[id_]) for id_ in restored),
        *(selector(nodes[id_]) + "+" for id_ in other),
    )
    return Narrowing(select=selectors, state=kept.folder, defer=True)
