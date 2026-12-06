#!/bin/sh
# Exercise release guards and the build call without Docker.
set -eu
release_source=$(pwd)/scripts/platform.d/release.sh
release_fixture=$(mktemp -d)
trap 'rm -rf "$release_fixture"' EXIT
export RELEASE_STATE="$release_fixture/state" ANALYTICS_PROJECT=release-test
git init -q "$release_fixture/repo"

commit() (
    cd "$release_fixture/repo"
    printf '%s\n' "$1" > VERSION
    printf '# Changelog\n\n%s\n' "$2" > CHANGELOG.md
    # A release ships the contract; the third argument leaves it out.
    if [ "${3:-}" = no-contract ]; then rm -f contract.json; else echo '{}' > contract.json; fi
    mkdir -p deploy/compose
    : > deploy/compose/compose.yaml
    git add -A
    git -c user.name=test -c user.email=test@example.com commit -qm "$1"
    git rev-parse HEAD
)

run_release() (
    cd "$release_fixture/repo"
    # Called by the sourced release command.
    # shellcheck disable=SC2317,SC2329
    docker() {
        echo "docker $*" >> "$RELEASE_STATE/trace"
        case "$1" in
            image)
                image=$(eval "printf %s \"\${$#}\"")
                label="$RELEASE_STATE/$(printf %s "$image" | tr ':/' '__')"
                [ -f "$label" ] || return 1
                case "$*" in
                    *'.Id'*) echo "sha256:$image" ;;
                    *) cat "$label" ;;
                esac
                ;;
            compose)
                test -f "$3/compose.yaml"
                # Every build input, the client folder included, comes from the export.
                case "${CLIENT_DIR:-}" in
                    "${3%/deploy/compose}"/*) ;;
                    *) return 94 ;;
                esac
                for component in control-plane ingestion transformations; do
                    printf '%s\n' "$TOOLKIT_REVISION" > \
                        "$RELEASE_STATE/analytics-${component}_$TOOLKIT_VERSION"
                done
                echo "built $TOOLKIT_VERSION $TOOLKIT_REVISION" >> "$RELEASE_STATE/trace"
                ;;
            *) return 93 ;;
        esac
    }
    # shellcheck source=/dev/null
    . "$release_source"
)

reset_state() {
    rm -rf "$RELEASE_STATE"
    mkdir "$RELEASE_STATE"
}

expect_failure() {
    reset_state
    expected=$1
    shift
    if run_release "$@" > "$RELEASE_STATE/out" 2>&1; then
        echo "Release unexpectedly passed: $expected" >&2
        exit 1
    fi
    grep -q "$expected" "$RELEASE_STATE/out"
}

commit 1.2 '## 1.2' > /dev/null
expect_failure 'VERSION must be MAJOR.MINOR.PATCH'

commit 0.1.0 '## 0.0.9' > /dev/null
expect_failure "no '## 0.1.0' section"

commit 0.1.0 '## 0.1.0' no-contract > /dev/null
expect_failure 'contract.json is missing'

first=$(commit 0.1.0 '## 0.1.0')
reset_state
run_release > /dev/null
grep -qx "built 0.1.0 $first" "$RELEASE_STATE/trace"
# The toolkit's transformations image, not a client image built on it.
grep -q -- '-f .*/deploy/compose/release.yaml --profile toolkit build webserver ingestion transformations-toolkit$' \
    "$RELEASE_STATE/trace"

# A second build of the same commit changes nothing.
: > "$RELEASE_STATE/trace"
run_release | grep -q 'already exist'
if grep -q built "$RELEASE_STATE/trace"; then exit 1; fi

# The same version from another commit is refused.
second=$(commit 0.1.0 '## 0.1.0
Changed notes.')
if run_release > "$RELEASE_STATE/out" 2>&1; then
    echo "Rebuilt an existing version from another commit" >&2
    exit 1
fi
grep -q "built from $first, not $second" "$RELEASE_STATE/out"

# shellcheck source=/dev/null
if (cd "$release_fixture/repo" && set -- no-such-rev && . "$release_source") \
    > "$RELEASE_STATE/out" 2>&1; then
    echo "Accepted an unknown revision" >&2
    exit 1
fi
grep -q 'Unknown revision: no-such-rev' "$RELEASE_STATE/out"
# nightly builds the nightly tag's commit, without a VERSION section, and
# rebuilds when the tag moves.
expect_failure 'No nightly tag here' nightly
night=$(commit 0.1.1 '## 0.0.9')
git -C "$release_fixture/repo" tag nightly "$night"
reset_state
run_release nightly > /dev/null
grep -qx "built nightly $night" "$RELEASE_STATE/trace"
: > "$RELEASE_STATE/trace"
run_release nightly | grep -q 'already exist'
if grep -q built "$RELEASE_STATE/trace"; then exit 1; fi
later=$(commit 0.1.1 '## 0.0.9
Later.')
git -C "$release_fixture/repo" tag --force nightly "$later" > /dev/null
run_release nightly > /dev/null
grep -qx "built nightly $later" "$RELEASE_STATE/trace"
echo "Release guards hold: version format, changelog section, immutable tags, nightly."
