#!/bin/sh
# Exercise failure cleanup without starting Docker.
set -eu
verify_source=$(pwd)/scripts/platform.d/verify.sh
verify_fixture=$(mktemp -d)
trap 'rm -rf "$verify_fixture"' EXIT
mkdir -p "$verify_fixture/scripts"
cat > "$verify_fixture/scripts/validate-scripts.sh" <<'SH'
#!/bin/sh
echo scripts >> "$VERIFY_TRACE"
exit "${VERIFY_SCRIPTS_STATUS:-0}"
SH
cat > "$verify_fixture/scripts/platform" <<'SH'
#!/bin/sh
if [ "$2" = check ]; then
    shift
    echo "$*" >> "$VERIFY_TRACE"
elif [ "$2" = config ]; then
    echo "$*" >> "$VERIFY_TRACE"
else
    echo "$2" >> "$VERIFY_TRACE"
    [ "$2" != "${VERIFY_FAILS:-smoke}" ] || exit 42
fi
SH
chmod +x "$verify_fixture/scripts/platform"
export VERIFY_TRACE="$verify_fixture/trace"
export DOCKER_SOCKET_GID=0 ANALYTICS_PROJECT=verify-test
# Cases run as CI does, where the full check is allowed, unless they clear CI.
export CI=1
run_verify() (
    cd "$verify_fixture"
    # Called by the sourced verification command.
    # shellcheck disable=SC2317,SC2329
    compose() { echo "$*" >> "$VERIFY_TRACE"; }
    # shellcheck disable=SC2317,SC2329
    docker() {
        echo "docker $*" >> "$VERIFY_TRACE"
        [ "$1" != ps ] || echo run-1
    }
    # shellcheck source=/dev/null
    . "$verify_source"
)
run_verify && verify_rc=0 || verify_rc=$?
test "$verify_rc" = 42
expect_cleanup() {
    printf 'logs --no-color\ndocker ps -aq --filter label=analytics/project=%s\n' "$ANALYTICS_PROJECT"
    printf 'docker rm -f run-1\n%s\n' "$1"
}
{ printf 'scripts\nci config --quiet\ndevelopment config --quiet\ndevelopment config --quiet\ncheck\nupgrade\nup\nsmoke\n'; expect_cleanup 'down --volumes'; } > "$verify_fixture/expected"
diff "$verify_fixture/expected" "$VERIFY_TRACE"
# Integration still runs, but package checks retain the router's base selection.
: > "$VERIFY_TRACE"
run_verify --base origin/main && verify_rc=0 || verify_rc=$?
test "$verify_rc" = 42
{ printf 'scripts\nci config --quiet\ndevelopment config --quiet\ndevelopment config --quiet\ncheck --base origin/main\nupgrade\nup\nsmoke\n'; expect_cleanup 'down --volumes'; } > "$verify_fixture/expected"
diff "$verify_fixture/expected" "$VERIFY_TRACE"
# A failed upgrade rehearsal starts no stack, and cleanup still runs.
: > "$VERIFY_TRACE"
VERIFY_FAILS=upgrade run_verify && verify_rc=0 || verify_rc=$?
test "$verify_rc" = 42
{ printf 'scripts\nci config --quiet\ndevelopment config --quiet\ndevelopment config --quiet\ncheck\nupgrade\n'; expect_cleanup 'down --volumes'; } > "$verify_fixture/expected"
diff "$verify_fixture/expected" "$VERIFY_TRACE"
# Refuse malformed options before any check or Docker operation.
for arguments in --base '--base origin/main extra' --unknown; do
    : > "$VERIFY_TRACE"
    # shellcheck disable=SC2086 # Each case is an argument list.
    run_verify $arguments && verify_rc=0 || verify_rc=$?
    test "$verify_rc" = 2
    test ! -s "$VERIFY_TRACE"
done
# Outside CI the full check never runs: verify needs a base.
: > "$VERIFY_TRACE"
CI='' run_verify 2>/dev/null && verify_rc=0 || verify_rc=$?
export CI=1
test "$verify_rc" = 2
test ! -s "$VERIFY_TRACE"
: > "$VERIFY_TRACE"
export VERIFY_SCRIPTS_STATUS=43
run_verify && verify_rc=0 || verify_rc=$?
test "$verify_rc" = 43
{ printf 'scripts\n'; expect_cleanup 'down --volumes'; } > "$verify_fixture/expected"
diff "$verify_fixture/expected" "$VERIFY_TRACE"
# The default project keeps its named volumes between runs.
: > "$VERIFY_TRACE"
export ANALYTICS_PROJECT=analytics-ci
run_verify && verify_rc=0 || verify_rc=$?
test "$verify_rc" = 43
{ printf 'scripts\n'; expect_cleanup down; } > "$verify_fixture/expected"
diff "$verify_fixture/expected" "$VERIFY_TRACE"
echo 'Verify failure preserves status, captures logs, and cleans up'
