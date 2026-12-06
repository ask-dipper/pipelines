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
into SQL, such as a new named connection or another reporting time zone. A run
whose settings differ from the kept ones, or whose dbt version does, therefore
reads no kept build, as when none is kept: it builds everything. The kept
files hold no secret and no row of data.
"""

import json
import os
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
BUILD = "build.json"
# What a check selects beside the toolkit staging the kept build left out.
CHANGED = "state:modified+"
CHECKED_TYPES = ("model", "seed", "snapshot", "test", "unit_test")
# What a build after loads selects whole, beside models.
NODE_TYPES = ("seed", "snapshot", "test", "unit_test")
UNION_CONNECTIONS = "macro.analytics_toolkit.union_connections"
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


def settings(env: Mapping[str, str]) -> dict[str, str]:
    """What renders the project besides its files: the client settings
    ``analytics-dbt`` generates, the warehouse and raw files the profile and
    sources name, and the dbt version. None of them is a secret."""
    generated = dbt_env(env)
    return {
        **{name: generated.get(name, "") for name in RENDERING},
        "dbt": version("dbt-core"),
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


def keep(
    env: Mapping[str, str], namespace: str, target: Path, skipped: Unloaded
) -> None:
    """Keep the build in ``target`` as ``namespace``'s last successful one."""
    folder = _folder(env, namespace)
    if folder is None:
        return
    folder.mkdir(parents=True, exist_ok=True)
    built = {
        "invocation": _invocation(target / MANIFEST),
        "settings": settings(env),
        "skipped_models": list(skipped.models),
    }
    _replace(target / MANIFEST, folder / MANIFEST)
    record = target / BUILD
    _ = record.write_text(json.dumps(built))
    _replace(record, folder / BUILD)


def last_build(env: Mapping[str, str], namespace: str, into: Path) -> KeptBuild | None:
    """Copy ``namespace``'s kept build into ``into``; None when none is kept,
    when it was rendered with other settings, or when it is being replaced."""
    folder = _folder(env, namespace)
    if folder is None or not (folder / BUILD).is_file():
        return None
    into.mkdir(parents=True, exist_ok=True)
    _ = shutil.copyfile(folder / MANIFEST, into / MANIFEST)
    built = mapping(read_json(folder / BUILD))
    if built["invocation"] != _invocation(into / MANIFEST):
        return None
    if built["settings"] != settings(env):
        return None
    return KeptBuild(into, tuple(map(text, sequence(built["skipped_models"]))))


def _listed(output: str) -> list[str]:
    """The node IDs ``dbt ls --output json`` printed, one object a line."""
    lines = [line for line in output.splitlines() if line.startswith("{")]
    return [text(mapping(_json(line))["unique_id"]) for line in lines]


def _json(line: str) -> object:
    return cast(object, json.loads(line))


def changed(
    env: Mapping[str, str], where: Where, kept: KeptBuild, kinds: Iterable[str]
) -> list[str]:
    """Parse the project and list the nodes of ``kinds`` that changed since
    ``kept`` or depend on one that did."""
    options = ["--quiet", "--select", CHANGED, "--state", str(kept.folder)]
    listed = ["--resource-type", *kinds, "--output", "json"]
    keys = ["--output-keys", "unique_id"]
    return _listed(run_output(env, "ls", where, *options, *listed, *keys))


def _nodes(manifest: object) -> dict[str, object]:
    return mapping(mapping(manifest)["nodes"])


def _selector(node: object) -> str:
    """A selector for exactly this node: its fully qualified name."""
    return "fqn:" + ".".join(map(text, sequence(mapping(node)["fqn"])))


def _is_view(node: object) -> bool:
    """A view whose SQL depends on the project's files alone. One that reads
    every connection of a source lists the connections whose raw tables were
    there when it was built, so a connection's first load re-creates it."""
    entry = mapping(node)
    config = mapping(entry["config"])
    macros = sequence(mapping(entry.get("depends_on") or {}).get("macros") or [])
    reads_warehouse = UNION_CONNECTIONS in macros
    view = entry["resource_type"] == "model" and config["materialized"] == "view"
    return view and not reads_warehouse


@dataclass(frozen=True)
class AfterLoads:
    """A build after loads: what it selects, and the views it leaves in place
    unless they changed since the kept build."""

    narrowing: Narrowing
    views: tuple[str, ...] = ()


def unchanged_views(manifest: object, kept: KeptBuild, skipped: Unloaded) -> AfterLoads:
    """Select everything but the views in the warehouse that the kept build
    built, on a warehouse that binds a view when it is read; of those, select
    the ones that changed since or read a node that did (``state:modified+``)."""
    metadata = mapping(mapping(manifest)["metadata"])
    if metadata.get("adapter_type") != "duckdb":
        return AfterLoads(EVERYTHING)
    nodes = _nodes(manifest)
    left = set(skipped.views) - set(skipped.models) - set(kept.skipped)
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


def draft_changes(manifest: object, kept: KeptBuild, skipped: Unloaded) -> Narrowing:
    """Build what a draft changes, what depends on it, and the toolkit
    staging the kept build left out that has loaded since; read the rest
    from the kept build's namespace."""
    nodes = _nodes(manifest)
    loaded = set(kept.skipped) - set(skipped.models)
    restored = sorted(id_ for id_ in loaded if id_ in nodes)
    selectors = (CHANGED, *(_selector(nodes[id_]) for id_ in restored))
    return Narrowing(select=selectors, state=kept.folder, defer=True)
