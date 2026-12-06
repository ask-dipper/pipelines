"""Check model declarations and test blocking declarations in a dbt manifest.

Every governed model (``governed_projects``: the root project and the toolkit
package) declares its owner, row grain, and either a
key or the reason it has none. A declared key has blocking not-null tests and a
blocking uniqueness test: ``unique`` for one column, or a
``unique_combination`` test over exactly the key columns. Data tests use native
severity: error fails the build, warn does not.

Every governed model, source and source table is described, and each
model schema (a logical collection such as ``staging``) has one
``meta.schema_description``, set beside ``+schema`` in ``dbt_project.yml``.
"""

from analytics_transformations.layer_dependencies import governed_projects
from analytics_transformations.manifest_values import (
    Problem,
    blocking_tests,
    check_blocking,
    has_unique_check,
    identifier,
    mapping,
    sequence,
    text,
)

DECLARATIONS = "model_declarations"
DOCUMENTATION = "documentation"


def _check_declaration(
    model_id: str, node: dict[str, object], tests: dict[str, dict[str, object]]
) -> None:
    meta = mapping(mapping(node.get("config")).get("meta", {}))
    missing = [name for name in ("owner", "grain") if not _described(meta.get(name))]
    if missing:
        raise ValueError(f"{model_id}: declare meta {' and '.join(missing)}")
    _ = text(meta.get("owner")), text(meta.get("grain"))
    has_key = "key" in meta
    reason = meta.get("no_unique_key_reason")
    if has_key == (reason is not None):
        raise ValueError(
            f"{model_id}: declare exactly one of meta key or no_unique_key_reason"
        )
    if reason is not None:
        _ = text(reason), blocking_tests(model_id, tests)
        return
    key = tuple(identifier(item) for item in sequence(meta.get("key")))
    columns = set(mapping(node.get("columns", {})))
    if not key or len(set(key)) != len(key) or not set(key) <= columns:
        raise ValueError(f"{model_id}: key must name distinct documented columns")
    found = blocking_tests(model_id, tests)
    if not set(key) <= found.not_null:
        raise ValueError(
            f"{model_id}: key columns need blocking not-null tests{found.note()}"
        )
    if not has_unique_check(found, key):
        raise ValueError(
            f"{model_id}: key needs a blocking unique test, or for a composite "
            f"key a blocking unique_combination test over the key{found.note()}"
        )


def _governed(
    data: object,
) -> tuple[dict[str, dict[str, object]], dict[str, dict[str, object]]]:
    """The governed models and data tests in a manifest, by unique id."""
    projects = governed_projects(data)
    nodes = {
        key: mapping(value)
        for key, value in mapping(mapping(data).get("nodes")).items()
    }
    tests = {
        key: node
        for key, node in nodes.items()
        if node.get("resource_type") == "test" and node.get("package_name") in projects
    }
    models = {
        key: node
        for key, node in sorted(nodes.items())
        if node.get("resource_type") == "model" and node.get("package_name") in projects
    }
    return models, tests


def declaration_problems(data: object) -> list[Problem]:
    """Every governed model's and data test's broken declaration, one each."""
    models, tests = _governed(data)
    found: list[Problem] = []
    for test_id, test in sorted(tests.items()):
        try:
            _ = check_blocking(test_id, test)
        except ValueError as error:
            found.append(Problem(DECLARATIONS, test_id, str(error)))
    for model_id, node in models.items():
        try:
            _check_declaration(model_id, node, tests)
        except ValueError as error:
            found.append(Problem(DECLARATIONS, model_id, str(error)))
    return found


def _described(value: object) -> bool:
    return bool(str(value or "").strip())


def documentation_problems(data: object) -> list[Problem]:
    """Every governed model, schema and source that is not described. Column
    descriptions are checked with column declarations."""
    projects = governed_projects(data)
    schemas: dict[str, str] = {}
    found: list[Problem] = []

    def problem(node: str, message: str) -> None:
        found.append(Problem(DOCUMENTATION, node, message))

    for model_id, value in sorted(mapping(mapping(data).get("nodes")).items()):
        node = mapping(value)
        if (
            node.get("resource_type") != "model"
            or node.get("package_name") not in projects
        ):
            continue
        if not _described(node.get("description")):
            problem(model_id, f"{model_id}: add a model description")
        config = mapping(node.get("config"))
        schema = str(config.get("schema") or "default")
        described = mapping(config.get("meta", {})).get("schema_description")
        if not _described(described):
            problem(
                model_id,
                f"{model_id}: describe schema {schema} with meta schema_description",
            )
        elif schemas.setdefault(schema, str(described)) != str(described):
            problem(model_id, f"schema {schema}: declare one schema_description")
    return [*found, *_source_problems(data, projects)]


def _source_problems(data: object, projects: frozenset[str]) -> list[Problem]:
    """Every governed source table without a source or table description."""
    found: list[Problem] = []
    sources = mapping(mapping(data).get("sources", {}))
    for source_id, value in sorted(sources.items()):
        source = mapping(value)
        if source.get("package_name") not in projects:
            continue
        if not _described(source.get("source_description")):
            found.append(
                Problem(
                    DOCUMENTATION, source_id, f"{source_id}: add a source description"
                )
            )
        if not _described(source.get("description")):
            found.append(
                Problem(
                    DOCUMENTATION, source_id, f"{source_id}: add a table description"
                )
            )
    return found
