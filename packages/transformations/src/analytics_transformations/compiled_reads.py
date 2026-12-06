"""Find what a model's compiled SQL reads without ``ref()`` or ``source()``.

Model SQL reaches relations through ``ref()`` and ``source()``, so dbt knows
its lineage and builds its inputs first (ADR 0022). Once dbt has compiled a
model, every relation those calls name is a node in its ``depends_on``, and
``{{ this }}`` is its own. sqlglot parses the compiled SQL in the adapter's
dialect, so Jinja and macros have already rendered. A table the SQL reads
that is none of those and no CTE of the statement is reported, as are files,
stages and calls other than ``ROW_FUNCTIONS``. SQL sqlglot cannot parse is
reported too, rather than passed unread.

An ephemeral model has no relation: dbt inlines it as a CTE, so what it
reads is declared for each model that refs it. A build that defers to a
state manifest (``--defer --state``) resolves ``ref()`` to the state's
relation for a node it does not build. dbt leaves that out of the manifest it
writes, so the caller passes the state manifest, and a dependency's relation
there is declared too.

A source marked ``meta.connections`` (ADR 0067) is read in each enabled
connection's dataset, ``raw_<source>_<connection>``, through
``union_connections()``, so its table is declared in any such schema.

The checks run on the manifest a build or compile writes, which holds each
compiled node's ``compiled_code``; a parse leaves it out.
"""

import re
from collections.abc import Iterator, Mapping
from typing import cast

from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import SqlglotError

from analytics_transformations.layer_dependencies import governed_projects
from analytics_transformations.manifest_values import Problem, mapping, sequence, text

RULE = "compiled_reads"
# Table functions that produce rows without naming stored data.
ROW_FUNCTIONS = frozenset(
    {"flatten", "generate_series", "generator", "range", "split_to_table", "unnest"}
)
# The same functions as sqlglot types them.
_ROW_EXPRESSIONS = (exp.Explode, exp.GenerateSeries, exp.Unnest)

type Name = tuple[str, str, str]


def _parse(sql: str, dialect: str) -> list[exp.Expression]:
    found = Dialect.get_or_raise(dialect)
    tokens = found.tokenizer_class().tokenize(sql)
    return [tree for tree in found.parser_class().parse(tokens, sql) if tree]


def _name(table: exp.Table) -> Name:
    return (table.catalog.lower(), table.db.lower(), table.name.lower())


def _shown(table: exp.Table) -> str:
    def quoted(part: exp.Expression) -> bool:
        return isinstance(part, exp.Identifier) and part.quoted

    return ".".join(
        f'"{part.name}"' if quoted(part) else part.name for part in table.parts
    )


def _function(call: exp.Func) -> str | None:
    """``call``'s name when it reads stored data, None for a row function."""
    if isinstance(call, _ROW_EXPRESSIONS):
        return None
    name = (call.name if isinstance(call, exp.Anonymous) else call.sql_name()).lower()
    return None if name in ROW_FUNCTIONS else f"{name}(...)"


def _findings(
    tree: exp.Expression, declared: frozenset[Name], connections: frozenset[Name]
) -> Iterator[str]:
    ctes = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    for table in tree.find_all(exp.Table):
        inner = cast(object, table.args.get("this"))
        if isinstance(inner, exp.Var) and table.name.startswith("@"):
            yield "a stage"
        elif isinstance(inner, exp.Func):
            if (call := _function(inner)) is not None:
                yield call
        elif table.db or table.name.lower() not in ctes:
            catalog, schema, name = _name(table)
            if (catalog, schema, name) in declared or any(
                name == identifier and re.fullmatch(rf"{prefix}_\w+", schema)
                for _, prefix, identifier in connections
            ):
                continue
            yield _shown(table)
    # Snowflake's TABLE(...) wraps a function or a relation's name.
    for rows in tree.find_all(exp.TableFromRows):
        inner = cast(object, rows.args.get("this"))
        if not isinstance(inner, exp.Func) or _function(inner) is not None:
            yield "table(...)"


def undeclared_reads(
    sql: str,
    declared: frozenset[Name],
    *,
    dialect: str,
    connections: frozenset[Name] = frozenset(),
) -> list[str]:
    """What compiled ``sql`` reads beyond the ``declared`` relations and its
    own CTEs. ``connections`` are connection sources' relations as
    ``(database, raw_<source>, identifier)``, declared in any of their
    connections' schemas."""
    try:
        trees = _parse(sql, dialect)
    except SqlglotError as error:
        first = str(error).splitlines()[0]
        return [f"SQL the check cannot parse ({first})"]
    return [
        finding for tree in trees for finding in _findings(tree, declared, connections)
    ]


def _relation(name: str, dialect: str) -> Name:
    """The parts of a node's ``relation_name``, as the SQL that names it."""
    [tree] = _parse(f"select * from {name}", dialect)
    table = tree.find(exp.Table)
    if table is None:
        raise ValueError(f"Expected a relation name, not {name}")
    return _name(table)


def compiled_read_problems(data: object, *, state: object = None) -> list[Problem]:
    """A problem for each read of each compiled model in the governed
    projects that bypasses ``ref()`` and ``source()``. ``state`` is the
    manifest a deferring build read the nodes it did not build from."""
    manifest = mapping(data)
    deferred: Mapping[str, object] = mapping(mapping(state or {}).get("nodes") or {})
    dialect = text(mapping(manifest.get("metadata")).get("adapter_type"))
    nodes: Mapping[str, object] = mapping(manifest.get("nodes"))
    sources: Mapping[str, object] = mapping(manifest.get("sources"))
    projects = governed_projects(data)
    problems: list[Problem] = []
    for unique_id, value in sorted(nodes.items()):
        node = mapping(value)
        sql = node.get("compiled_code")
        if (
            node.get("resource_type") != "model"
            or node.get("package_name") not in projects
            or node.get("language") != "sql"
            or not isinstance(sql, str)
        ):
            continue
        declared: set[Name] = set()
        connections: set[Name] = set()
        for current, found in _reachable(unique_id, nodes, sources):
            for named in (found, mapping(deferred.get(current) or {})):
                if isinstance(relation := named.get("relation_name"), str):
                    declared.add(_relation(relation, dialect))
            relation = found.get("relation_name")
            if isinstance(relation, str) and mapping(found.get("meta") or {}).get(
                "connections"
            ):
                database, _, identifier = _relation(relation, dialect)
                prefix = f"raw_{text(found.get('source_name'))}".lower()
                connections.add((database, prefix, identifier))
        problems.extend(
            Problem(
                RULE,
                unique_id,
                f"{node.get('name')} reads {finding} without ref() or source()",
            )
            for finding in undeclared_reads(
                sql,
                frozenset(declared),
                dialect=dialect,
                connections=frozenset(connections),
            )
        )
    return problems


def _reachable(
    unique_id: str, nodes: Mapping[str, object], sources: Mapping[str, object]
) -> Iterator[tuple[str, Mapping[str, object]]]:
    """The node, then each node or source its compiled SQL can name: its
    dependencies, and through an ephemeral model, which dbt inlines as a CTE
    with no relation of its own, that model's dependencies."""
    seen: set[str] = set()
    waiting = [unique_id]
    while waiting:
        current = waiting.pop()
        if current in seen:
            continue
        seen.add(current)
        found = mapping(nodes.get(current) or sources.get(current) or {})
        yield current, found
        if current == unique_id or found.get("relation_name") is None:
            waiting.extend(_depends_on(found))


def _depends_on(node: Mapping[str, object]) -> list[str]:
    nodes = sequence(mapping(node.get("depends_on") or {}).get("nodes") or [])
    return [item for item in nodes if isinstance(item, str)]
