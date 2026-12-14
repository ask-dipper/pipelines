"""What a build after loads leaves in place (ADR 0079, ADR 0086, ADR 0093).

A view that needs no re-creating since the namespace's last successful build
(``dbt_state``) is left on a warehouse that binds a view when it is read. A
build the sensor starts leaves tables too: dlt records each finished load of
a raw dataset in the dataset's ``_dlt_loads``, and a successful build keeps
the last load it read for each dbt source. A table whose every upstream
source has the load it had then holds the rows a rebuild would write, unless
something no load mark shows can change them; such a table is built.
"""

import re
from dataclasses import dataclass

from analytics_transformations.dbt_runs import EVERYTHING, Narrowing, Unloaded
from analytics_transformations.dbt_state import (
    CHANGED,
    NODE_TYPES,
    TOOLKIT_PACKAGE,
    UNION_CONNECTIONS,
    KeptBuild,
    calling,
    changed_unit_tests,
    depends_on,
    descendants,
    failure_tables,
    moved,
    reads_connections,
    selector,
    tested,
    toolkit_hooks,
)
from analytics_transformations.manifest_values import mapping

# dbt's macros that query the warehouse while a model's SQL renders.
QUERIES = ("macro.dbt.run_query", "macro.dbt.statement")
# The models whose relation is a table that holds rows until it is rebuilt.
TABLES = ("table", "incremental")
# dbt's materializations, whose writes are known. What another one writes on
# each build is not.
KNOWN = ("view", "ephemeral", *TABLES)
# dbt parses without running an ``execute`` branch, so lists no macro called
# there. Built-in generic tests use adapter.dispatch to choose SQL, not to
# query the warehouse. Quoting names and asking the adapter type are pure too.
UNSEEN = re.compile(
    r"\b(execute|run_query|statement|adapter(?!\s*\.\s*(dispatch|quote|type)\s*\())\b"
)


@dataclass(frozen=True)
class AfterLoads:
    """A build after loads: what it selects, and the views and tables it
    leaves in place unless they changed since the kept build."""

    narrowing: Narrowing
    views: tuple[str, ...] = ()
    tables: tuple[str, ...] = ()


def unchanged_views(
    manifest: object,
    kept: KeptBuild,
    skipped: Unloaded,
    affected: set[str] | None = None,
) -> AfterLoads:
    """Leave unchanged toolkit views in place. Only a same-day sensor build
    supplies ``affected``: it can also leave tables and unrelated tests out.
    dbt selects tests of rebuilt models eagerly and ``state:modified+`` adds
    project changes, including new and edited tests."""
    # dbt runs unit tests only with their model. Forcing an unchanged view
    # to build for its unit test would also select all its data tests.
    required = tested(manifest)
    if affected is not None:
        required &= affected
    views = _views(manifest, kept, skipped, required)
    tables = _left(manifest, skipped, affected) if affected is not None else []
    left = {*views, *tables}
    if not left:
        return AfterLoads(EVERYTHING)
    found = mapping(mapping(manifest)["nodes"])
    models = sorted(
        id_
        for id_, node in found.items()
        if mapping(node)["resource_type"] == "model" and id_ not in left
    )
    kinds = [
        kind
        for kind in NODE_TYPES
        if affected is None or kind not in ("test", "unit_test")
    ]
    tests: list[str] = []
    if affected is not None:
        # A kept view can show new rows. A test of several inputs must run
        # even if only one changed, and even if none was rebuilt.
        tests = sorted(
            id_
            for id_ in affected & found.keys()
            if mapping(found[id_])["resource_type"] == "test"
        )
    selectors = (
        CHANGED,
        *(f"resource_type:{kind}" for kind in kinds),
        *(selector(found[id_]) for id_ in [*models, *tests]),
    )
    narrowing = Narrowing(select=selectors, state=kept.folder)
    return AfterLoads(narrowing, tuple(views), tuple(tables))


def _views(
    manifest: object, kept: KeptBuild, skipped: Unloaded, required: set[str]
) -> list[str]:
    metadata = mapping(mapping(manifest)["metadata"])
    if metadata.get("adapter_type") != "duckdb":
        return []
    found = mapping(mapping(manifest)["nodes"])
    left = set(skipped.views) - set(skipped.models) - set(kept.skipped)
    left -= required | moved(manifest, kept)
    readers = calling(manifest, UNION_CONNECTIONS)
    return sorted(id_ for id_ in left if id_ in found and _is_view(found[id_], readers))


def _is_view(node: object, readers: set[str]) -> bool:
    """A toolkit view whose SQL depends on the project's files alone. A
    client's view may render its SQL from the warehouse, as with
    ``run_query``, so only the toolkit's, whose macros are known, qualify."""
    entry = mapping(node)
    config = mapping(entry["config"])
    view = entry["resource_type"] == "model" and config["materialized"] == "view"
    ours = entry.get("package_name") == TOOLKIT_PACKAGE
    return (
        view
        and ours
        and toolkit_hooks(config)
        and not reads_connections(entry, readers)
    )


def unchanged(manifest: object, kept: KeptBuild, skipped: Unloaded) -> AfterLoads:
    """As ``unchanged_views``, and leave too the tables in the warehouse that
    the kept build built and that read no raw dataset with a load since."""
    return unchanged_views(manifest, kept, skipped, _affected(manifest, kept, skipped))


def _affected(manifest: object, kept: KeptBuild, skipped: Unloaded) -> set[str]:
    """Nodes whose data may have changed even when dbt sees no code change."""
    found = mapping(mapping(manifest)["nodes"])
    loads = skipped.loads
    changing = {
        id_
        for id_ in mapping(mapping(manifest).get("sources") or {})
        if loads.get(id_) is None or loads[id_] != kept.loads.get(id_)
    }
    macros = mapping(mapping(manifest).get("macros") or {})
    dynamic = {
        id_
        for id_, macro in macros.items()
        if UNSEEN.search(str(mapping(macro).get("macro_sql") or ""))
    }
    readers = calling(manifest, UNION_CONNECTIONS, *QUERIES, *dynamic)
    changing |= moved(manifest, kept) | set(kept.skipped)
    changing |= {
        id_
        for id_, table in failure_tables(manifest).items()
        if kept.failure_tables.get(id_) != table
    }
    changing |= {
        id_ for id_, node in found.items() if _path_seed(node) or _varies(node, readers)
    }
    # A changed unit test needs its own model but does not change its data.
    retest = tested(manifest, changed_unit_tests(manifest, kept))
    return descendants(manifest, changing) | retest


def _left(manifest: object, skipped: Unloaded, affected: set[str]) -> list[str]:
    """Keep only present, previously built tables with unchanged inputs and
    no new or changed unit test, which dbt runs only with its model."""
    found = mapping(mapping(manifest)["nodes"])
    left = set(skipped.present_tables) - set(skipped.models) - affected
    return sorted(
        id_
        for id_ in left
        if id_ in found and mapping(found[id_])["resource_type"] == "model"
        if mapping(mapping(found[id_])["config"])["materialized"] in TABLES
    )


def _varies(node: object, readers: set[str]) -> bool:
    """Whether a node's rows can change with no new load and no change to
    the project: a hook of a client's runs with the model, seed or snapshot,
    or the model's materialization is not dbt's, or its SQL lists a source's
    connections or may query the warehouse as it renders."""
    entry = mapping(node)
    config = mapping(entry.get("config") or {})
    if entry["resource_type"] in ("seed", "snapshot"):
        return not toolkit_hooks(config)
    if entry["resource_type"] == "test":
        if not depends_on(entry, "nodes"):
            return True
    elif entry["resource_type"] != "model":
        return False
    unknown = entry["resource_type"] == "model" and (
        not toolkit_hooks(config) or config.get("materialized") not in KNOWN
    )
    queries = UNSEEN.search(str(entry.get("raw_code") or "")) is not None
    return unknown or queries or bool(readers & set(depends_on(entry, "macros")))


def _path_seed(node: object) -> bool:
    entry = mapping(node)
    checksum = mapping(entry.get("checksum") or {})
    return entry["resource_type"] == "seed" and checksum.get("name") == "path"
