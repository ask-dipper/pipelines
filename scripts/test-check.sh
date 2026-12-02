#!/bin/sh
# Check concurrency, failure propagation, and prebuilt-image execution offline.
set -eu
check_source=$(pwd)/scripts/platform.d/check.sh
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
# The checked repository; traces and stubs stay outside it, so they are not changes.
repo="$fixture/repo"
mkdir -p "$repo/scripts" "$repo/packages/transformations/dbt/models" \
    "$repo/examples/sample-client" "$fixture/bin"
# The repository checks that check.sh runs first pass here: each is an empty
# file, found from check.sh so a new one needs no stub of its own.
check_stubs=$(sed -n -E 's/^(python3|sh) (scripts\/[a-z_-]+\.(py|sh)) \|\| exit \$\?$/\2/p' "$check_source")
for check_stub in $check_stubs; do
    : > "$repo/$check_stub"
done
cp scripts/ci_docs.py "$repo/scripts/"
# The packages check.sh and the router find: each folder with a pyproject.toml.
for check_fixture_package in ingestion transformations client-config; do
    mkdir -p "$repo/packages/$check_fixture_package"
    : > "$repo/packages/$check_fixture_package/pyproject.toml"
done
printf '[tool.dg]\n' | tee "$repo/packages/ingestion/pyproject.toml" \
    > "$repo/packages/transformations/pyproject.toml"
printf 'select 1\n' > "$repo/packages/transformations/dbt/models/orders.sql"
printf '# Guide\n' > "$repo/README.md"
# The sample client's check: the last lane, in the second pair of checks.
cat > "$repo/examples/sample-client/check" <<'SH'
#!/bin/sh
touch "$CHECK_STATE/sample-client.started"
printf '%s\n' "$TOOLKIT_VERSION" > "$CHECK_STATE/sample-client.version"
if [ "${EXPECT_PARALLEL:-0}" = 1 ]; then
    test -f "$CHECK_STATE/ingestion-check.finished" || exit 94
    test -f "$CHECK_STATE/transformations-check.finished" || exit 95
fi
touch "$CHECK_STATE/sample-client.finished"
case ":${FAIL_SERVICES:-}:" in
    *":sample-client:"*) exit 42 ;;
esac
SH
chmod +x "$repo/examples/sample-client/check"
git_fixture() {
    git -C "$repo" -c user.email=ci@example.invalid -c user.name='CI test' \
        -c commit.gpgsign=false "$@" >/dev/null
}
git_fixture init -b main
git_fixture add .
git_fixture commit -m base
base=$(git -C "$repo" rev-parse HEAD)
cat > "$fixture/bin/docker" <<'SH'
#!/bin/sh
# Docker's own CPU count, when a case sets one; otherwise the host's is used.
if [ "$1" = info ]; then
    [ -n "${DOCKER_CPUS:-}" ] || exit 1
    echo "$DOCKER_CPUS"
    exit 0
fi
test "$1 $2" = 'image inspect'
test "${MISSING_IMAGE:-}" != "$3"
SH
chmod +x "$fixture/bin/docker"
# A fixed CPU count keeps the compose arguments the same on every host.
cat > "$fixture/bin/nproc" <<'SH'
#!/bin/sh
echo "${CHECK_CPUS:-8}"
SH
chmod +x "$fixture/bin/nproc"
export PATH="$fixture/bin:$PATH"
# CI exports this override; the fixture tests the router's choice.
unset ANALYTICS_DBT_CHECKS
export CHECK_TRACE="$fixture/trace"
export CHECK_STATE="$fixture/state"

run_check() (
    cd "$repo"
    # Invoked indirectly by the sourced command, including in child processes.
    # shellcheck disable=SC2317,SC2329
    compose() {
        printf '%s\n' "$*" >> "$CHECK_TRACE"
        while [ "$1" = --profile ]; do shift 2; done
        case "$1" in
            config)
                shift 2 # config --images
                printf '%s\n' "$@"
                ;;
            build) test "${BUILD_FAILURE:-0}" = 0 ;;
            run)
                for service do
                    case "$service" in
                        *:/base:ro)
                            printf '%s\n' "${service%:/base:ro}" > "$CHECK_STATE/base-path"
                            cp -R "${service%:/base:ro}" "$CHECK_STATE/base"
                            ;;
                    esac
                done
                touch "$CHECK_STATE/$service.started"
                if [ "${EXPECT_PARALLEL:-0}" = 1 ]; then
                    case "$service" in
                        ingestion-check)
                            attempts=0
                            until [ -f "$CHECK_STATE/transformations-check.started" ]; do
                                attempts=$((attempts + 1))
                                [ "$attempts" -lt 40 ] || return 90
                                sleep 0.05
                            done
                            ;;
                        client-config-check)
                            test -f "$CHECK_STATE/ingestion-check.finished" || return 91
                            test -f "$CHECK_STATE/transformations-check.finished" || return 92
                            ;;
                    esac
                fi
                touch "$CHECK_STATE/$service.finished"
                case ":${FAIL_SERVICES:-}:" in
                    *":$service:"*) return 42 ;;
                esac
                ;;
            *) return 93 ;;
        esac
    }
    # shellcheck source=/dev/null
    . "$check_source"
)

reset_fixture() {
    # macOS sh can retain assignments made before shell-function calls.
    unset EXPECT_PARALLEL FAIL_SERVICES MISSING_IMAGE BUILD_FAILURE CHECK_CPUS ANALYTICS_DBT_CHECKS
    unset DOCKER_CPUS ANALYTICS_ENVIRONMENT
    # Cases run as CI does, where the full check is allowed, unless they clear CI.
    export CI=1
    rm -rf "$CHECK_STATE"
    mkdir "$CHECK_STATE"
    : > "$CHECK_TRACE"
}

reset_fixture
EXPECT_PARALLEL=1 run_check --no-build
test "$(find "$CHECK_STATE" -name '*.finished' | wc -l)" -eq 4
if grep -q ' build' "$CHECK_TRACE"; then exit 1; fi
# The sample client runs on the toolkit images built from this checkout.
grep -qx local "$CHECK_STATE/sample-client.version"
grep -q 'config --images .*transformations-toolkit$' "$CHECK_TRACE"

for failures in ingestion-check transformations-check ingestion-check:transformations-check \
    client-config-check sample-client; do
    reset_fixture
    if EXPECT_PARALLEL=1 FAIL_SERVICES="$failures" run_check --no-build; then
        echo "Lost failure: $failures" >&2
        exit 1
    fi
    test "$(find "$CHECK_STATE" -name '*.finished' | wc -l)" -eq 4
done

reset_fixture
run_check client-config --no-build
test -f "$CHECK_STATE/client-config-check.finished"
test "$(find "$CHECK_STATE" -name '*.started' | wc -l)" -eq 1

reset_fixture
if MISSING_IMAGE=ingestion-check run_check --no-build; then
    echo 'Missing prebuilt image unexpectedly passed' >&2
    exit 1
fi
if grep -q ' run ' "$CHECK_TRACE"; then exit 1; fi

reset_fixture
if MISSING_IMAGE=transformations-toolkit run_check sample-client --no-build; then
    echo 'Missing toolkit image unexpectedly passed' >&2
    exit 1
fi
test ! -e "$CHECK_STATE/sample-client.started"

reset_fixture
if BUILD_FAILURE=1 run_check; then
    echo 'Build failure unexpectedly passed' >&2
    exit 1
fi
if grep -q ' run ' "$CHECK_TRACE"; then exit 1; fi

reset_fixture
run_check client-config --no-cache
grep -q 'build client-config-check --no-cache' "$CHECK_TRACE"
reset_fixture
run_check sample-client --no-cache
grep -q -- '--profile toolkit build transformations-toolkit --no-cache' "$CHECK_TRACE"
test -f "$CHECK_STATE/sample-client.finished"
test "$(find "$CHECK_STATE" -name '*.started' | wc -l)" -eq 1
# Without a base, every package and every dbt test runs (ADR 0026), and only
# the dbt package check receives the dbt selection.
reset_fixture
run_check --no-build
grep -q 'run --rm --no-deps --pull never -T -e DBT_CHECKS=all transformations-check' "$CHECK_TRACE"
grep -q 'run --rm --no-deps --pull never -T ingestion-check' "$CHECK_TRACE"
# On a small host, the two pytest packages share the CPUs.
reset_fixture
CHECK_CPUS=4 run_check --no-build
grep -q -- '-T -e PYTEST_WORKERS=2 -e DBT_CHECKS=all transformations-check' "$CHECK_TRACE"
grep -q -- '-T -e PYTEST_WORKERS=2 ingestion-check' "$CHECK_TRACE"
# Docker's CPU count decides, since a capped Docker has fewer than the host.
reset_fixture
CHECK_CPUS=8 DOCKER_CPUS=4 run_check --no-build
grep -q -- '-T -e PYTEST_WORKERS=2 ingestion-check' "$CHECK_TRACE"
# An explicit dbt selection overrides the router's.
reset_fixture
ANALYTICS_DBT_CHECKS=none run_check --no-build
grep -q -- '-T -e DBT_CHECKS=none transformations-check' "$CHECK_TRACE"

# A dbt model change checks the changed dbt tests against the extracted base.
reset_fixture
printf 'select 2\n' > "$repo/packages/transformations/dbt/models/orders.sql"
run_check --base "$base" --no-build
# The model is in the toolkit image, so the sample client runs too.
test "$(find "$CHECK_STATE" -name '*.started' | wc -l)" -eq 2
test -f "$CHECK_STATE/sample-client.finished"
grep -q -- '-e DBT_CHECKS=changed -e DBT_BASE_PROJECT=/base -v .*:/base:ro transformations-check' "$CHECK_TRACE"
grep -qx 'select 1' "$CHECK_STATE/base/dbt/models/orders.sql"
test ! -e "$(cat "$CHECK_STATE/base-path")"
git_fixture checkout -- .

# The router chooses packages unless one is named.
mkdir -p "$repo/packages/ingestion/src"
printf 'pass\n' > "$repo/packages/ingestion/src/source.py"
reset_fixture
run_check --base "$base" --no-build
test -f "$CHECK_STATE/ingestion-check.finished"
test "$(find "$CHECK_STATE" -name '*.started' | wc -l)" -eq 1
reset_fixture
run_check transformations --base "$base" --no-build
grep -q -- '-T -e DBT_CHECKS=none transformations-check' "$CHECK_TRACE"
rm -r "$repo/packages/ingestion/src"

# A documentation-only change builds and runs no package, but checks its links.
printf '# Guide\n\nSee [setup](docs/setup.md).\n' > "$repo/README.md"
reset_fixture
if run_check --base "$base" 2>/dev/null; then
    echo 'Broken documentation link unexpectedly passed' >&2
    exit 1
fi
test ! -s "$CHECK_TRACE"
mkdir "$repo/docs"
printf '# Setup\n' > "$repo/docs/setup.md"
reset_fixture
run_check --base "$base"
test ! -s "$CHECK_TRACE"
git_fixture checkout -- .
rm -r "$repo/docs"

for arguments in --base 'unknown --base'; do
    reset_fixture
    # Word splitting is intended: each case is an argument list.
    # shellcheck disable=SC2086
    if run_check $arguments 2>/dev/null; then
        echo "Invalid arguments unexpectedly passed: $arguments" >&2
        exit 1
    fi
    test ! -s "$CHECK_TRACE"
done

# Outside CI the full check never runs. A ci check needs a base.
reset_fixture
if CI='' ANALYTICS_ENVIRONMENT=ci run_check --no-build 2>/dev/null; then
    echo 'A full check outside CI unexpectedly ran' >&2
    exit 1
fi
test ! -s "$CHECK_TRACE"
reset_fixture
if CI='' ANALYTICS_ENVIRONMENT=local run_check --base no-such-commit --no-build 2>/dev/null; then
    echo 'An unknown base unexpectedly passed' >&2
    exit 1
fi
test ! -s "$CHECK_TRACE"
# A local check compares with main: an unchanged checkout runs no package.
reset_fixture
CI='' ANALYTICS_ENVIRONMENT=local run_check --no-build
test ! -s "$CHECK_TRACE"
# A named package still runs, without the dbt tests.
reset_fixture
CI='' ANALYTICS_ENVIRONMENT=local run_check transformations --no-build
grep -q -- '-T -e DBT_CHECKS=none transformations-check' "$CHECK_TRACE"
test "$(find "$CHECK_STATE" -name '*.started' | wc -l)" -eq 1
# Only the changed package runs.
mkdir -p "$repo/packages/ingestion/src"
printf 'pass\n' > "$repo/packages/ingestion/src/source.py"
reset_fixture
CI='' ANALYTICS_ENVIRONMENT=local run_check --no-build
test -f "$CHECK_STATE/ingestion-check.finished"
test "$(find "$CHECK_STATE" -name '*.started' | wc -l)" -eq 1
rm -r "$repo/packages/ingestion/src"
# A change that selects every dbt test in CI runs the changed dbt tests here.
mkdir -p "$repo/packages/transformations/src"
printf 'pass\n' > "$repo/packages/transformations/src/build.py"
reset_fixture
CI='' ANALYTICS_ENVIRONMENT=local run_check --no-build
grep -q -- '-e DBT_CHECKS=changed -e DBT_BASE_PROJECT=/base -v .*:/base:ro transformations-check' "$CHECK_TRACE"
reset_fixture
CI='' ANALYTICS_ENVIRONMENT=local ANALYTICS_DBT_CHECKS=all run_check --no-build
grep -q -- '-e DBT_CHECKS=changed ' "$CHECK_TRACE"
rm -r "$repo/packages/transformations/src"

echo 'Package checks preserve failures, run at most two at once, require prebuilt images, follow the change router, and never run in full outside CI'
