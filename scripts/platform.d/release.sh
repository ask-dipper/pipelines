# shellcheck shell=sh
# summary: Build and tag versioned toolkit images from a commit: release [REV|nightly]
# targets: local

# ADR 0036: a toolkit version names one set of images built from one commit.
# The build reads VERSION, CHANGELOG.md and contract.json from that commit and
# builds from an export of it, so uncommitted files never reach a release
# image. A numbered version that already has images from another commit is
# never rebuilt; only nightly's images follow its tag. This tree may be a
# folder of a larger repository: REV:./file and git archive read it from there.

if [ "$#" -gt 1 ]; then
    echo 'Usage: scripts/platform local release [REV|nightly]' >&2
    exit 2
fi
# shellcheck source=/dev/null
. scripts/release-names.env
# ADR 0083: `nightly` builds the commit the nightly tag names, as version
# nightly. It is the one version whose images are rebuilt when its tag moves.
release_nightly=
if [ "${1:-}" = nightly ]; then
    release_nightly=true
    release_version=nightly
    release_rev=$(git rev-parse --verify --quiet "refs/tags/$NIGHTLY_TAG^{commit}") || {
        echo "No $NIGHTLY_TAG tag here; fetch it: git fetch --force origin refs/tags/$NIGHTLY_TAG:refs/tags/$NIGHTLY_TAG" >&2
        exit 2
    }
else
    release_rev=$(git rev-parse --verify --quiet "${1:-HEAD}^{commit}") || {
        echo "Unknown revision: ${1:-HEAD}" >&2
        exit 2
    }
    release_version=$(git show "$release_rev:./VERSION" 2>/dev/null) || {
        echo "VERSION is missing at $release_rev" >&2
        exit 1
    }
    if ! printf '%s\n' "$release_version" | grep -Eqx '(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)'; then
        echo "VERSION must be MAJOR.MINOR.PATCH, found: $release_version" >&2
        exit 1
    fi
    if ! git show "$release_rev:./CHANGELOG.md" 2>/dev/null | grep -Fqx "## $release_version"; then
        echo "CHANGELOG.md at $release_rev has no '## $release_version' section" >&2
        exit 1
    fi
fi
# A release ships contract.json, what users may rely on. Checks keep it equal
# to the code; a release only refuses a commit that has none.
if ! git cat-file -e "$release_rev:./contract.json" 2>/dev/null; then
    echo "contract.json is missing at $release_rev" >&2
    exit 1
fi

# A version released before this tree moved to another repository has images
# that name the old commit. deploy/release-commits.txt, when it exists, lists
# "<old commit> <version>" for each. Those images stand for the commit that the
# version's tag names now, whose files are the same.
release_moved() {
    [ -f deploy/release-commits.txt ] &&
        grep -Fqx "$1 $release_version" deploy/release-commits.txt &&
        [ "$(git rev-parse --verify --quiet \
            "refs/tags/$RELEASE_TAG_PREFIX$release_version^{commit}")" = "$release_rev" ]
}

release_components="control-plane ingestion transformations"
release_missing=
for release_component in $release_components; do
    release_image="analytics-$release_component:$release_version"
    if release_built=$(docker image inspect --format \
        '{{ index .Config.Labels "org.opencontainers.image.revision" }}' \
        "$release_image" 2>/dev/null); then
        if [ "$release_built" = "$release_rev" ] || release_moved "$release_built"; then
            :
        elif [ -n "$release_nightly" ]; then
            release_missing="$release_missing $release_component"
        else
            echo "$release_image was built from ${release_built:-an unknown commit}, not $release_rev." >&2
            echo "Images are immutable: bump VERSION and add its CHANGELOG.md section." >&2
            exit 1
        fi
    else
        release_missing="$release_missing $release_component"
    fi
done
if [ -z "$release_missing" ]; then
    echo "Toolkit $release_version images already exist for $release_rev."
    exit 0
fi

release_tree=$(mktemp -d)
release_cleanup() {
    release_rc=$?
    trap - EXIT
    rm -rf "$release_tree"
    exit "$release_rc"
}
trap release_cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
git archive "$release_rev" | tar -x -C "$release_tree"

# Webserver and daemon share the control-plane image. Transformations is the
# toolkit image; a client builds its own image FROM it. Compose still resolves
# the client service, so point its folder into the export as well.
TOOLKIT_VERSION=$release_version TOOLKIT_REVISION=$release_rev \
    CLIENT_DIR="$release_tree/examples/sample-client" docker compose \
    --project-directory "$release_tree/deploy/compose" \
    --project-name "$ANALYTICS_PROJECT-release" \
    --env-file "$release_tree/deploy/compose/.env.local.example" \
    -f "$release_tree/deploy/compose/compose.yaml" \
    -f "$release_tree/deploy/compose/release.yaml" \
    --profile toolkit build webserver ingestion transformations-toolkit || exit

for release_component in $release_components; do
    release_image="analytics-$release_component:$release_version"
    release_built=$(docker image inspect --format \
        '{{ index .Config.Labels "org.opencontainers.image.revision" }}' \
        "$release_image") || exit
    if [ "$release_built" != "$release_rev" ]; then
        echo "$release_image is missing its revision label" >&2
        exit 1
    fi
    echo "$release_image $(docker image inspect --format '{{ .Id }}' "$release_image")"
done
echo "Built toolkit $release_version from $release_rev."
