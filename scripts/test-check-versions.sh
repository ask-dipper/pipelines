#!/bin/sh
# Shared exact pins must match across Python projects.
set -eu
versions_source=$(pwd)/scripts/check-versions.sh
versions_fixture=$(mktemp -d)
trap 'rm -rf "$versions_fixture"' EXIT

write() {
    mkdir -p "$versions_fixture/$1"
    printf '%s\n' "$2" > "$versions_fixture/$1/pyproject.toml"
}
check() {
    sh "$versions_source" "$versions_fixture"/*/pyproject.toml \
        > "$versions_fixture/out" 2>&1
}

write a '[project]
dependencies = ["dagster==1.13.25", "dlt[duckdb,snowflake]==1.31.0", "Py_YAML==6.0.3"]
[dependency-groups]
dev = ["ruff==0.16.10", "pytest==9.1.1"]'
write b '[project]
dependencies = ["dagster==1.13.25", "dlt[ducklake]==1.31.0", "pyyaml==6.0.3"]
[dependency-groups]
dev = ["ruff==0.16.10", "pytest>=9"]
[build-system]
requires = ["hatchling==1.32.4"]'
# A pin in one project only, and a range beside a pin, are not compared.
write c '[project]
dependencies = ["dagster-webserver==1.13.25"]'
check
grep -q 'match' "$versions_fixture/out"

# A development tool differs: the check names it, both versions and both files.
write c '[project]
dependencies = ["dagster-webserver==1.13.25"]
[dependency-groups]
dev = ["ruff==0.16.9"]'
if check; then
    echo 'A differing ruff pin unexpectedly passed' >&2
    exit 1
fi
grep -q 'ruff' "$versions_fixture/out"
grep -q '0.16.9' "$versions_fixture/out"
grep -q '0.16.10' "$versions_fixture/out"
grep -q 'c/pyproject.toml' "$versions_fixture/out"

# Extras and name spelling do not hide a difference.
write c '[project]
dependencies = ["dlt[duckdb]==1.30.0"]'
if check; then
    echo 'A differing dlt pin unexpectedly passed' >&2
    exit 1
fi
grep -q 'dlt' "$versions_fixture/out"
write c '[project]
dependencies = ["PYYAML==6.0.2"]'
if check; then
    echo 'A differing PyYAML pin unexpectedly passed' >&2
    exit 1
fi

# The repository's own projects pass.
sh "$versions_source" > "$versions_fixture/out"
echo 'Shared pins must match across Python projects'
