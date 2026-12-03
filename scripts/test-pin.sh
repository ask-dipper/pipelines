#!/bin/sh
# pin.sh changes one pin in every project that declares it and relocks them.
set -eu
pin_source=$(pwd)/scripts/pin.sh
pin_fixture=$(mktemp -d)
trap 'rm -rf "$pin_fixture"' EXIT

mkdir -p "$pin_fixture/bin" "$pin_fixture/packages/a" "$pin_fixture/packages/b" \
    "$pin_fixture/deploy/c"
# A stand-in for uv that records where it locked.
cat > "$pin_fixture/bin/uv" <<'STUB'
#!/bin/sh
echo "$(basename "$PWD") $*" >> "$PIN_LOCKED"
if [ "$(basename "$PWD")" = "${PIN_FAILS:-}" ]; then exit 1; fi
echo locked > uv.lock
STUB
chmod +x "$pin_fixture/bin/uv"
printf '%s\n' 'dependencies = ["dlt[duckdb,snowflake]==1.31.0", "ruff==0.16.10"]' \
    > "$pin_fixture/packages/a/pyproject.toml"
printf '%s\n' 'dependencies = ["dlt==1.31.0", "ruff-extra==0.16.10"]' \
    > "$pin_fixture/packages/b/pyproject.toml"
printf '%s\n' 'dev = ["ruff==0.16.10", "pytest==9.1.1"]' \
    > "$pin_fixture/deploy/c/pyproject.toml"
for pin_project in packages/a packages/b deploy/c; do
    echo before > "$pin_fixture/$pin_project/uv.lock"
done
pin() {
    (cd "$pin_fixture" && PIN_LOCKED="$pin_fixture/locked" \
        PATH="$pin_fixture/bin:$PATH" sh "$pin_source" "$@") \
        > "$pin_fixture/out" 2>&1
}

# Only the named pin changes, and only its projects relock.
pin ruff 0.16.11
grep -q '"ruff==0.16.11"\]' "$pin_fixture/packages/a/pyproject.toml"
grep -q '"ruff-extra==0.16.10"' "$pin_fixture/packages/b/pyproject.toml"
grep -q '"ruff==0.16.11", "pytest==9.1.1"' "$pin_fixture/deploy/c/pyproject.toml"
[ "$(sort "$pin_fixture/locked" | tr '\n' ' ')" = 'a lock c lock ' ]

# Extras stay as each project wrote them.
pin dlt 1.32.0
grep -q '"dlt\[duckdb,snowflake\]==1.32.0"' "$pin_fixture/packages/a/pyproject.toml"
grep -q '"dlt==1.32.0"' "$pin_fixture/packages/b/pyproject.toml"

# A project that does not resolve leaves every project as it was.
echo before > "$pin_fixture/packages/a/uv.lock"
if PIN_FAILS=c pin ruff 9.9.9; then
    echo 'A pin that does not resolve unexpectedly passed' >&2
    exit 1
fi
grep -q '"ruff==0.16.11"\]' "$pin_fixture/packages/a/pyproject.toml"
grep -q '"ruff==0.16.11", "pytest==9.1.1"' "$pin_fixture/deploy/c/pyproject.toml"
grep -q before "$pin_fixture/packages/a/uv.lock"
[ -z "$(find "$pin_fixture" -name '*.before')" ]

# A name no project pins is an error.
if pin missing 1.0; then
    echo 'An unknown pin unexpectedly passed' >&2
    exit 1
fi
grep -q 'No project pins missing' "$pin_fixture/out"
echo 'pin.sh changes one pin everywhere it is declared and relocks'
