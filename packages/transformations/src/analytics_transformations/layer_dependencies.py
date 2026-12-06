"""Check ADR 0022's forward-only layer dependencies in a parsed dbt manifest.

``manifest_checks`` runs these rules after ``dbt parse``.

A model's folder under ``models/`` sets its layer, and its name prefix must
name the same layer. Layers read only from the layers ADR 0022 allows:

- staging reads its own source, seeds, snapshots, and staging models of the
  same source;
- intermediate reads staging and intermediate models;
- marts read staging, intermediate, and mart models.

Staging model names follow ``stg_<source>__<entity>``. Data tests, seeds and
snapshots may read anything. The rules govern the root project and the toolkit
package, ``analytics_toolkit``, so a client project and the toolkit models it
installs follow them alike (``governed_projects``). Models from other installed
packages count as staging inputs, like sources.

Persisted relations need portable identifiers, the ``<namespace>_<layer>``
schema the schema macro gives them, and no case-insensitive collisions. The
macro itself validates the namespace and each custom schema; this check catches
a client project that bypasses it.

Model SQL must reach relations through ``ref()`` or ``source()``; see
``find_hard_coded_relations``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, cast

type Layer = Literal["staging", "intermediate", "marts"]

LAYER_PREFIXES: dict[Layer, tuple[str, ...]] = {
    "staging": ("stg_",),
    "intermediate": ("int_",),
    "marts": ("fct_", "dim_"),
}
MODEL_READS: dict[Layer, frozenset[Layer]] = {
    "staging": frozenset({"staging"}),
    "intermediate": frozenset({"staging", "intermediate"}),
    "marts": frozenset({"staging", "intermediate", "marts"}),
}
# The toolkit's dbt project (packages/transformations/dbt). A client project
# installs it as a package and is governed together with it.
TOOLKIT_PROJECT = "analytics_toolkit"
# Models from other installed packages sit outside these layers, like sources.
STAGING_INPUTS = frozenset({"source", "package model"})
# Seeds and snapshots are already clean, typed tables, so every layer reads them.
SHARED_INPUTS = frozenset({"seed", "snapshot"})
# Function resources are not relations, so any layer may call them.
ALWAYS_ALLOWED = frozenset({"function"})
AUXILIARY_SCHEMAS = {"seed": "seeds", "snapshot": "snapshots", "test": "test_failures"}


@dataclass(frozen=True)
class Resource:
    unique_id: str
    resource_type: str
    name: str
    package: str
    path: str
    dependencies: tuple[str, ...]
    language: str
    raw_code: str
    alias: str = ""
    database: str = ""
    schema: str = ""
    materialized: str = ""
    store_failures: bool = False


@dataclass(frozen=True, order=True)
class Violation:
    resource: str
    rule: str
    detail: str

    def __str__(self) -> str:
        return f"{self.resource}: {self.rule}: {self.detail}"


def _mapping(value: object, where: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError(f"Expected an object at {where}")
    return cast(dict[str, object], value)


def _text(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"Expected a string at {where}")
    return value


def _dependencies(node: dict[str, object], where: str) -> tuple[str, ...]:
    depends_on = _mapping(node.get("depends_on", {}), f"{where}.depends_on")
    nodes = depends_on.get("nodes", [])
    if not isinstance(nodes, list):
        raise ValueError(f"Expected a list at {where}.depends_on.nodes")
    return tuple(
        _text(item, f"{where}.depends_on.nodes") for item in cast(list[object], nodes)
    )


def parse_manifest(data: object) -> list[Resource]:
    """Read the nodes and dependencies the rules need from a dbt manifest."""
    manifest = _mapping(data, "manifest")
    resources: list[Resource] = []
    for unique_id, value in _mapping(manifest.get("nodes", {}), "nodes").items():
        where = f"nodes.{unique_id}"
        node = _mapping(value, where)
        config = _mapping(node.get("config", {}), f"{where}.config")
        resources.append(
            Resource(
                unique_id=unique_id,
                resource_type=_text(
                    node.get("resource_type"), f"{where}.resource_type"
                ),
                name=_text(node.get("name"), f"{where}.name"),
                package=_text(node.get("package_name", ""), f"{where}.package_name"),
                path=_text(node.get("original_file_path", ""), where),
                dependencies=_dependencies(node, where),
                language=_text(node.get("language", "sql") or "sql", where),
                raw_code=_text(node.get("raw_code", "") or "", where),
                alias=_text(node.get("alias", "") or "", f"{where}.alias"),
                database=_text(node.get("database", "") or "", f"{where}.database"),
                schema=_text(node.get("schema", "") or "", f"{where}.schema"),
                materialized=_text(config.get("materialized", "") or "", where),
                store_failures=config.get("store_failures") is True
                or config.get("store_failures_as") in ("table", "view"),
            )
        )
    return resources


def governed_projects(data: object) -> frozenset[str]:
    """The packages whose resources the rules govern: the manifest's root
    project, which is a client project or the toolkit itself, and the toolkit."""
    metadata = _mapping(_mapping(data, "manifest").get("metadata", {}), "metadata")
    root = _text(metadata.get("project_name"), "metadata.project_name")
    return frozenset({root, TOOLKIT_PROJECT})


def model_layer(path: str) -> Layer | None:
    """The layer of the model whose file is ``path`` in its project: the
    folder under ``models/`` that names one, or None. Every check that asks
    which layer a model is in asks this."""
    parts = Path(path).parts
    if len(parts) < 3 or parts[0] != "models":
        return None
    for layer in LAYER_PREFIXES:
        if parts[1] == layer:
            return layer
    return None


def _prefix_layer(name: str) -> Layer | None:
    for layer, prefixes in LAYER_PREFIXES.items():
        if name.startswith(prefixes):
            return layer
    return None


_STAGING_NAME = re.compile(r"stg_([a-z0-9]+(?:_[a-z0-9]+)*)__[a-z0-9]+(?:_[a-z0-9]+)*")


def _staging_source(name: str) -> str:
    return name.removeprefix("stg_").partition("__")[0]


def _other_source(
    model: Resource, dependency_id: str, dependency_type: str
) -> list[Violation]:
    """A staging model's read of a source other than the one its name gives:
    ADR 0072 drops a source's staging with it, so each belongs to one."""
    source = dependency_id.split(".")[2] if dependency_type == "source" else None
    if (
        source is None
        or not _STAGING_NAME.fullmatch(model.name)
        or source == _staging_source(model.name)
    ):
        return []
    return [
        Violation(
            model.name,
            "cross-source-staging",
            f"reads source {source}; staging reads its own source only",
        )
    ]


def _layer_violations(model: Resource) -> list[Violation]:
    folder = model_layer(model.path)
    prefix = _prefix_layer(model.name)
    if folder is None:
        expected = ", ".join(f"models/{layer}/" for layer in LAYER_PREFIXES)
        return [
            Violation(
                model.name, "unknown-layer", f"{model.path} is outside {expected}"
            )
        ]
    if prefix != folder:
        prefixes = " or ".join(LAYER_PREFIXES[folder])
        return [
            Violation(
                model.name,
                "prefix-mismatch",
                f"{folder} models must start with {prefixes}",
            )
        ]
    if folder == "staging" and not _STAGING_NAME.fullmatch(model.name):
        return [
            Violation(
                model.name,
                "staging-name",
                "staging models must be named stg_<source>__<entity>",
            )
        ]
    return []


def _persisted(resource: Resource) -> bool:
    return (
        resource.resource_type in {"seed", "snapshot"}
        or resource.resource_type == "model"
        and resource.materialized != "ephemeral"
        or resource.resource_type == "test"
        and resource.store_failures
    )


# Snowflake's 255-character identifier limit is the portable ceiling. DuckDB
# compares even quoted identifiers case-insensitively, so quoting cannot rescue
# case collisions. Database names are deployment-owned and may be uppercase.
_PORTABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")


def _identifier_violations(
    resources: list[Resource], namespace: str | None
) -> list[Violation]:
    violations: list[Violation] = []
    relations: dict[tuple[str, str, str], str] = {}
    for resource in filter(_persisted, resources):
        alias = resource.alias or resource.name
        if not _PORTABLE.fullmatch(alias):
            violations.append(
                Violation(
                    resource.name,
                    "identifier",
                    f"persisted identifier {alias} must be portable "
                    "and at most 255 characters",
                )
            )
        kind = resource.resource_type
        suffix = (
            model_layer(resource.path)
            if kind == "model"
            else AUXILIARY_SCHEMAS.get(kind)
        )
        if (
            namespace is not None
            and suffix
            and resource.schema != f"{namespace}_{suffix}"
        ):
            violations.append(
                Violation(
                    resource.name,
                    "resource-schema",
                    f"expected schema {namespace}_{suffix}, got {resource.schema}",
                )
            )
        if resource.schema:
            key = (
                resource.database.casefold(),
                resource.schema.casefold(),
                alias.casefold(),
            )
            previous = relations.get(key)
            if previous is not None:
                violations.append(
                    Violation(
                        resource.name,
                        "identifier-collision",
                        f"physical relation collides with {previous}",
                    )
                )
            relations[key] = resource.unique_id
    return violations


def _dependency_violations(
    model: Resource,
    layer: Layer,
    layers: dict[str, Layer],
    by_id: dict[str, Resource],
    projects: frozenset[str],
) -> list[Violation]:
    violations: list[Violation] = []
    for dependency_id in model.dependencies:
        dependency_type = dependency_id.partition(".")[0]
        if dependency_type in ALWAYS_ALLOWED | SHARED_INPUTS:
            continue
        dependency = by_id.get(dependency_id)
        dependency_layer = layers.get(dependency_id)
        if (
            dependency_type == "model"
            and dependency
            and dependency.package not in projects
        ):
            dependency_type = "package model"
        elif dependency_type == "model" and dependency_layer is None:
            continue  # The dependency reports its own layer violation.
        if layer == "staging" and dependency_type in STAGING_INPUTS:
            violations.extend(_other_source(model, dependency_id, dependency_type))
            continue
        name = dependency.name if dependency else dependency_id
        target = (
            f"{dependency_layer} model {name}"
            if dependency_layer
            else f"{dependency_type} {name}"
        )
        if dependency_layer in MODEL_READS[layer]:
            if (
                layer == "staging"
                and _STAGING_NAME.fullmatch(name)
                and _STAGING_NAME.fullmatch(model.name)
                and _staging_source(name) != _staging_source(model.name)
            ):
                violations.append(
                    Violation(
                        model.name,
                        "cross-source-staging",
                        f"reads {target}; staging reads its own source only",
                    )
                )
            continue
        allowed = {
            "staging": (
                "sources, seeds, snapshots, package models, "
                "and same-source staging models"
            ),
            "intermediate": "seeds, snapshots, staging and intermediate models",
            "marts": "seeds, snapshots, staging, intermediate, and mart models",
        }[layer]
        violations.append(
            Violation(
                model.name,
                "forbidden-dependency",
                f"reads {target}; {layer} reads {allowed}",
            )
        )
    return violations


_JINJA = re.compile(r"\{#.*?#\}|\{%.*?%\}|\{\{(.*?)\}\}", re.DOTALL)
_DECLARED = re.compile(r"\s*(?:(?:ref|source)\s*\(|this\s*$)")
_PLACEHOLDER = re.compile(r"__jinja_(\d+)__")
# Comments vanish; a string literal becomes an empty one.
_NOISE = re.compile(r"--[^\n]*|/\*.*?\*/|('(?:[^']|'')*')", re.DOTALL)
# Functions whose arguments may contain FROM without reading a relation.
_VALUE_FUNCTIONS = re.compile(
    r"\b(?:extract|trim|substring|position|overlay)\s*\([^()]*\)", re.IGNORECASE
)
_NAME = r'(?:"[^"]*"|[\w$]+)'
# The first target after FROM or JOIN: a stage, a string, or a dotted name,
# with the opening of a call. IS [NOT] DISTINCT FROM compares values.
_TARGET = re.compile(
    rf"(?<!distinct\s)\b(?:from|join)\s+(?:lateral\s+)?"
    rf"(@|''|{_NAME}(?:\s*\.\s*{_NAME})*)(\s*\(\s*(\w*))?",
    re.IGNORECASE,
)
# Table functions that produce rows without naming stored data.
ROW_FUNCTIONS = frozenset(
    {"flatten", "generate_series", "generator", "range", "split_to_table", "unnest"}
)


def _display(name: str, expressions: list[str]) -> str:
    """Restore the Jinja expressions that placeholders stand for in ``name``."""
    return _PLACEHOLDER.sub(
        lambda match: f"{{{{ {expressions[int(match.group(1))]} }}}}", name
    )


def _call_finding(name: str, inner: str) -> str | None:
    function = name.rpartition(".")[2].strip('"').lower()
    if function in ROW_FUNCTIONS or (
        function == "table" and inner.lower() in ROW_FUNCTIONS
    ):
        return None
    return f"{function}(...)"


def _finding(target: re.Match[str], expressions: list[str]) -> str | None:
    """Describe one FROM or JOIN target that bypasses ``ref()`` and ``source()``."""
    name, call, inner = target.group(1, 2, 3)
    if name == "@":
        return "a stage"
    if name == "''":
        return "a string literal"
    if call:
        return _call_finding(name, inner)
    placeholder = _PLACEHOLDER.fullmatch(name)
    if placeholder and _DECLARED.match(expressions[int(placeholder.group(1))]):
        return None
    if placeholder or "." in name:
        return _display(name, expressions)
    return None


def find_hard_coded_relations(sql: str) -> list[str]:
    """Return FROM and JOIN targets that bypass ``ref()`` and ``source()``.

    A pattern check, not a SQL parser. It reports qualified names, Jinja other
    than ``ref()``, ``source()`` and ``{{ this }}``, string literals, stages
    and calls other than ``ROW_FUNCTIONS``. An unqualified name passes as a
    CTE, and only the first relation of a comma-separated FROM list is read.
    """
    expressions: list[str] = []

    def jinja(match: re.Match[str]) -> str:
        if match.group(1) is None:
            return " "
        expressions.append(match.group(1).strip())
        return f"__jinja_{len(expressions) - 1}__"

    sql = _JINJA.sub(jinja, sql)
    sql = _NOISE.sub(lambda match: " '' " if match.group(1) else " ", sql)
    sql = _VALUE_FUNCTIONS.sub(" ", sql)
    return [
        finding
        for target in _TARGET.finditer(sql)
        if (finding := _finding(target, expressions)) is not None
    ]


def check(
    resources: list[Resource],
    projects: frozenset[str],
    *,
    namespace: str | None = None,
) -> list[Violation]:
    """Return every layer violation in the resources of ``projects``, sorted.

    Resources from other installed dbt packages are not checked.
    """
    by_id = {resource.unique_id: resource for resource in resources}
    resources = [resource for resource in resources if resource.package in projects]
    models = [resource for resource in resources if resource.resource_type == "model"]
    layers: dict[str, Layer] = {}
    for model in models:
        if (folder := model_layer(model.path)) is not None:
            layers[model.unique_id] = folder
    violations = _identifier_violations(resources, namespace)
    for model in models:
        violations.extend(_layer_violations(model))
        if (layer := layers.get(model.unique_id)) is not None:
            violations.extend(
                _dependency_violations(model, layer, layers, by_id, projects)
            )
        if model.language == "sql":
            violations.extend(
                Violation(
                    model.name,
                    "hard-coded-relation",
                    f"reads {relation} without ref() or source()",
                )
                for relation in find_hard_coded_relations(model.raw_code)
            )
    return sorted(violations)
