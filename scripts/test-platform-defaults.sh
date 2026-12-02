#!/bin/sh
# Check the dispatcher's default env file, project name and client per target.
set -eu
platform_source=$(pwd)/scripts/platform
defaults_fixture=$(mktemp -d)
trap 'rm -rf "$defaults_fixture"' EXIT
checkout="$defaults_fixture/My Change.2"
mkdir -p "$checkout/scripts/platform.d" "$checkout/deploy/compose" \
    "$checkout/examples/sample-client" "$defaults_fixture/client"
cp "$platform_source" "$checkout/scripts/platform"
cat > "$checkout/scripts/platform.d/print.sh" <<'SH'
# shellcheck shell=sh
# summary: Print resolved defaults
# targets: local ci development
echo "$env_file $ANALYTICS_PROJECT $CLIENT_DIR"
SH
cat > "$checkout/scripts/platform.d/overlays.sh" <<'SH'
# shellcheck shell=sh
# summary: Print the Compose overlays
# targets: local ci development
echo "$overlays"
SH
cat > "$checkout/scripts/platform.d/builder.sh" <<'SH'
# shellcheck shell=sh
# summary: Print the Buildx builder Compose uses
# targets: local ci development
compose
SH
printf 'import os\nprint(os.environ.get("BUILDX_BUILDER", "default"))\n' \
    > "$checkout/scripts/run_context.py"

resolved() {
    env -u ANALYTICS_ENV_FILE -u ANALYTICS_PROJECT -u CLIENT_DIR -u ANALYTICS_GHA_CACHE \
        -u BUILDX_BUILDER -u CI -u HEAVY_CHECKS_QUEUED "$@"
}
expect() {
    if [ "$1" != "$2" ]; then
        echo "Expected '$2', got '$1'" >&2
        exit 1
    fi
}

sample="$checkout/examples/sample-client"

# Without a local env file both targets use the offline example, and both run
# the sample client.
expect "$(resolved sh "$checkout/scripts/platform" local print)" \
    "deploy/compose/.env.local.example analytics-my-change-2 $sample"
expect "$(resolved sh "$checkout/scripts/platform" ci print)" \
    "deploy/compose/.env.local.example analytics-ci $sample"

# A local env file is the local default; CI never reads it.
touch "$checkout/deploy/compose/.env.local"
expect "$(resolved sh "$checkout/scripts/platform" local print)" \
    "deploy/compose/.env.local analytics-my-change-2 $sample"
expect "$(resolved sh "$checkout/scripts/platform" ci print)" \
    "deploy/compose/.env.local.example analytics-ci $sample"

# Explicit settings still win.
expect "$(ANALYTICS_ENV_FILE=other.env ANALYTICS_PROJECT=chosen \
    CLIENT_DIR="$defaults_fixture/client" \
    sh "$checkout/scripts/platform" local print)" "other.env chosen $defaults_fixture/client"

# A relative client folder resolves from the repository root; a missing one
# stops before any command runs.
mkdir "$checkout/clients"
cp -R "$sample" "$checkout/clients/brand"
expect "$(CLIENT_DIR=clients/brand \
    env -u ANALYTICS_ENV_FILE -u ANALYTICS_PROJECT \
    sh "$checkout/scripts/platform" local print)" \
    "deploy/compose/.env.local analytics-my-change-2 $checkout/clients/brand"
if CLIENT_DIR="$defaults_fixture/missing" sh "$checkout/scripts/platform" local print \
    >/dev/null 2>"$defaults_fixture/missing.err"; then
    echo 'A missing client folder must fail' >&2
    exit 1
fi
grep -q 'CLIENT_DIR' "$defaults_fixture/missing.err"
# Each target adds its overlays to compose.yaml.
expect "$(resolved sh "$checkout/scripts/platform" local overlays)" "host local"
expect "$(resolved sh "$checkout/scripts/platform" ci overlays)" "ci"
expect "$(resolved env ANALYTICS_GHA_CACHE=1 sh "$checkout/scripts/platform" ci overlays)" "ci gha-cache"
# Only the cached CI builds use the Buildx builder that CI creates.
expect "$(resolved sh "$checkout/scripts/platform" ci builder)" "default"
expect "$(resolved env ANALYTICS_GHA_CACHE=1 sh "$checkout/scripts/platform" ci builder)" \
    "analytics-gha"

# Development reads only its own env file, which must exist, and gets its own
# stack beside the checkout's local one.
if resolved sh "$checkout/scripts/platform" development print \
    >/dev/null 2>"$defaults_fixture/development.err"; then
    echo 'Development without its env file must fail' >&2
    exit 1
fi
grep -q 'deploy/compose/.env.development' "$defaults_fixture/development.err"
touch "$checkout/deploy/compose/.env.development" "$checkout/deploy/compose/ducklake.yaml"
printf 'version: 1\nwarehouse: ducklake  # the lake\n' > "$sample/client.yaml"
expect "$(resolved sh "$checkout/scripts/platform" development print)" \
    "deploy/compose/.env.development analytics-my-change-2-development $sample"

# Development adds the overlay for the warehouse client.yaml names.
expect "$(resolved sh "$checkout/scripts/platform" development overlays)" \
    "host development ducklake"
touch "$checkout/deploy/compose/snowflake.yaml"
printf 'version: 1\nwarehouse: "snowflake"\n' > "$sample/client.yaml"
expect "$(resolved sh "$checkout/scripts/platform" development overlays)" \
    "host development snowflake"
rm "$checkout/deploy/compose/snowflake.yaml"
# A warehouse without an overlay, or an unknown one, stops before any command.
for warehouse in snowflake motherduck; do
    printf 'version: 1\nwarehouse: %s\n' "$warehouse" > "$sample/client.yaml"
    if resolved sh "$checkout/scripts/platform" development overlays \
        >/dev/null 2>"$defaults_fixture/warehouse.err"; then
        echo "Warehouse $warehouse must fail" >&2
        exit 1
    fi
    grep -q 'warehouse' "$defaults_fixture/warehouse.err"
done

# On a developer machine check and verify wait in the machine's queue, once.
# CI runs them directly, and so does a command that already holds its place.
printf 'version: 1\nwarehouse: ducklake\n' > "$sample/client.yaml"
for queued in check verify; do
    cat > "$checkout/scripts/platform.d/$queued.sh" <<'SH'
# shellcheck shell=sh
# summary: Print whether the command holds a place in the queue
# targets: local ci
echo "ran ${HEAVY_CHECKS_QUEUED:-0}"
SH
done
cat > "$checkout/scripts/queue.sh" <<'SH'
#!/bin/sh
echo queued
HEAVY_CHECKS_QUEUED=1 exec "$@"
SH
chmod +x "$checkout/scripts/queue.sh"
for queued in check verify; do
    expect "$(resolved sh "$checkout/scripts/platform" local "$queued")" "queued
ran 1"
    expect "$(resolved env CI=true sh "$checkout/scripts/platform" ci "$queued")" "ran 0"
    expect "$(resolved env HEAVY_CHECKS_QUEUED=1 sh "$checkout/scripts/platform" local "$queued")" "ran 1"
done
echo 'Platform defaults PASS'
