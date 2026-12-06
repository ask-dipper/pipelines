#!/bin/sh
set -eu

uv pip check
# Every imported dependency is declared (engineering-standards.md), so none
# arrives only because another package happens to require it.
python - <<'PY'
import ast
import re
import sys
import tomllib
from importlib.metadata import packages_distributions
from pathlib import Path


def normal(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


project = tomllib.loads(Path("pyproject.toml").read_text())
requirements = list(project["project"].get("dependencies", []))
for group in project.get("dependency-groups", {}).values():
    requirements += [item for item in group if isinstance(item, str)]
declared = {normal(re.match(r"[A-Za-z0-9._-]+", item)[0]) for item in requirements}
local = {path.name for path in Path("src").iterdir()} | {"tests", "conftest"}
owners = packages_distributions()
missing: dict[str, str] = {}
for path in sorted([*Path("src").rglob("*.py"), *Path("tests").rglob("*.py")]):
    for node in ast.walk(ast.parse(path.read_text(), str(path))):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and not node.level and node.module:
            names = [node.module]
        else:
            continue
        for name in names:
            top = name.split(".")[0]
            if top in sys.stdlib_module_names or top in local or top == "__future__":
                continue
            if not {normal(owner) for owner in owners.get(top, [])} & declared:
                missing.setdefault(top, str(path))
for top, path in sorted(missing.items()):
    print(f"{path} imports {top}, which pyproject.toml does not declare", file=sys.stderr)
sys.exit(1 if missing else 0)
PY
# Dagster definitions read the client configuration at load; each Dagster
# project keeps a check copy beside its tests.
if [ -z "${ANALYTICS_CLIENT_CONFIG:-}" ] && [ -f tests/client.yaml ]; then
    export ANALYTICS_CLIENT_CONFIG="$PWD/tests/client.yaml"
fi
ruff format --check src tests conftest.py
ruff check src tests conftest.py
basedpyright
if [ -n "${PYTEST_WORKERS:-}" ]; then
    pytest -n "$PYTEST_WORKERS"
else
    pytest
fi
# Dagster projects declare [tool.dg]; the client configuration library does not.
if grep -q '^\[tool\.dg\]' pyproject.toml; then
    dg check toml
    dg check defs
fi

# Verify that strict typing and the package boundary remain enforced.
probe=$(mktemp ./check-probe-XXXXXX.py)
trap 'rm -f "$probe" "$probe.log"' EXIT HUP INT TERM
cat > "$probe" <<'PY'
from typing import Any

def unsafe(value: Any) -> int:
    return value.missing

def unknown(value):
    return value

unneeded: int = 0  # pyright: ignore[reportAssignmentType]
PY
if basedpyright --project pyproject.toml "$probe" > "$probe.log" 2>&1; then
    echo "Unsafe typing probe unexpectedly passed" >&2
    exit 1
fi
grep -q reportExplicitAny "$probe.log"
grep -q reportAny "$probe.log"
grep -q reportUnknownParameterType "$probe.log"
grep -q reportUnnecessaryTypeIgnoreComment "$probe.log"

printf 'import %s\n' "${FORBIDDEN_IMPORT:?Set the sibling import to test}" > "$probe"
if ruff check "$probe" > "$probe.log" 2>&1; then
    echo "Undeclared sibling import unexpectedly passed" >&2
    exit 1
fi
grep -q TID251 "$probe.log"

if [ -d dbt ]; then
    uv pip check --python "$(dirname "${COLIBRI_EXECUTABLE:?Set the isolated lineage CLI}")/python"
    # Parsing resolves model schemas (namespace) and the sqlfluff dbt templater
    # opens the local target, so both steps share these settings. dbt reads
    # the client's sources and time zone only through analytics-dbt, which
    # derives them and the target from ANALYTICS_CLIENT_CONFIG (the check
    # client above) and ANALYTICS_ENVIRONMENT.
    export DBT_NAMESPACE=check ANALYTICS_ENVIRONMENT=ci DUCKDB_PATH=/tmp/check.duckdb
    analytics-dbt parse --project-dir dbt --profiles-dir dbt --quiet
    python -m analytics_transformations.manifest_checks dbt/target/manifest.json
    # A client that enables every source, so the manifest checks and the lint
    # see every model.
    all_sources="$PWD/tests/client-all-sources.yaml"
    ANALYTICS_CLIENT_CONFIG="$all_sources" analytics-dbt parse --project-dir dbt \
        --profiles-dir dbt --quiet --target-path target/all-sources
    python -m analytics_transformations.manifest_checks \
        dbt/target/all-sources/manifest.json
    # Pull requests lint only the model SQL that differs from the base, unless
    # the macros that template every model changed (ADR 0026). Configuration
    # changes already select every check.
    if [ "${DBT_CHECKS:-all}" = none ]; then
        set --
    elif [ "${DBT_CHECKS:-all}" = changed ] &&
        diff -rq dbt/macros "${DBT_BASE_PROJECT:?Set the base project}/dbt/macros" >/dev/null; then
        set --
        for model in $(find dbt/models -name '*.sql' | sort); do
            cmp -s "$model" "$DBT_BASE_PROJECT/$model" || set -- "$@" "$model"
        done
    else
        set -- dbt/models
    fi
    if [ $# -gt 0 ]; then
        ANALYTICS_CLIENT_CONFIG="$all_sources" \
            python -m analytics_transformations.client_dbt sqlfluff lint "$@"
    fi
fi
