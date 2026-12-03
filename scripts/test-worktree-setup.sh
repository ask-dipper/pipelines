#!/bin/sh
# Offline worktree bootstrap contract; dependency commands are fixtures.
set -eu
setup_source=$(pwd)/scripts/worktree-setup.sh
setup_fixture=$(mktemp -d)
setup_fixture=$(CDPATH='' cd -- "$setup_fixture" && pwd -P)
trap 'rm -rf "$setup_fixture"' EXIT
setup_primary="$setup_fixture/primary checkout"
setup_destination="$setup_fixture/new checkout"
mkdir -p "$setup_primary/deploy/compose" "$setup_destination/deploy/compose" \
    "$setup_destination/packages/ingestion" "$setup_destination/packages/transformations" \
    "$setup_destination/deploy/dagster" "$setup_fixture/bin"
# The projects setup finds: each folder with a pyproject.toml, in this order.
setup_projects='packages/client-config packages/ingestion packages/transformations
    packages/transformations/lineage deploy/dagster'
for setup_project in $setup_projects; do
    mkdir -p "$setup_destination/$setup_project"
    : > "$setup_destination/$setup_project/pyproject.toml"
done
# A folder without one is no project.
mkdir "$setup_destination/packages/notes"
# Nothing reads these; only the local stack's env file is copied.
for setup_unused in .env packages/ingestion/.env packages/transformations/.env; do
    mkdir -p "$(dirname "$setup_primary/$setup_unused")"
    printf 'unused fixture\n' > "$setup_primary/$setup_unused"
done
printf 'production fixture\n' > "$setup_primary/deploy/compose/.env.production"
printf 'local compose fixture\n' > "$setup_primary/deploy/compose/.env.local"
cat > "$setup_fixture/bin/uv" <<'SH'
#!/bin/sh
printf 'uv %s %s\n' "$*" "$UV_PROJECT_ENVIRONMENT" >> "$SETUP_TRACE"
[ "${SETUP_FAIL:-0}" = 0 ] || exit 42
SH
chmod +x "$setup_fixture/bin/uv"
export PATH="$setup_fixture/bin:$PATH" SETUP_TRACE="$setup_fixture/trace"
run_setup() (
    cd "$setup_destination"
    sh "$setup_source" "$setup_primary"
)
run_setup
setup_local="$setup_destination/deploy/compose/.env.local"
cmp "$setup_primary/deploy/compose/.env.local" "$setup_local"
case "$(uname -s)" in
    Darwin) setup_permissions=$(stat -f '%Lp' "$setup_local") ;;
    *) setup_permissions=$(stat -c '%a' "$setup_local") ;;
esac
test "$setup_permissions" = 600
test ! -e "$setup_destination/deploy/compose/.env.production"
for setup_unused in .env packages/ingestion/.env packages/transformations/.env; do
    test ! -e "$setup_destination/$setup_unused"
done
for setup_project in $setup_projects; do
    printf 'uv sync --project %s --locked %s/%s/.venv\n' \
        "$setup_project" "$setup_destination" "$setup_project"
done > "$setup_fixture/expected"
diff "$setup_fixture/expected" "$SETUP_TRACE"
printf 'keep edited\n' > "$setup_local"
run_setup
test "$(cat "$setup_local")" = 'keep edited'
# A failed install must stop before later packages run.
: > "$SETUP_TRACE"
export SETUP_FAIL=1
run_setup && setup_rc=0 || setup_rc=$?
test "$setup_rc" = 42
test "$(wc -l < "$SETUP_TRACE" | tr -d ' ')" = 1
# Do not follow an allowlisted local filename to another credentials file.
rm "$setup_primary/deploy/compose/.env.local" "$setup_local"
ln -s "$setup_primary/deploy/compose/.env.production" "$setup_primary/deploy/compose/.env.local"
run_setup && setup_rc=0 || setup_rc=$?
test "$setup_rc" = 2
test ! -e "$setup_local"
echo 'Worktree setup copies local env, preserves edits, isolates dependencies, and stops on failure'
