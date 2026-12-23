#!/bin/sh
# Run the scripts that read Git from a copy of this tree in a folder of
# another repository. The copy joins it as a merge whose first parent has no
# such folder, and the outer root has its own VERSION, CHANGELOG.md and tags.
# Docker, Compose and uv are stubs that record what they were given.
set -eu
nested_work=$(mktemp -d)
trap 'rm -rf "$nested_work"' EXIT
nested_outer=$nested_work/My-Checkout
nested_root=$nested_outer/pipelines
# shellcheck source=/dev/null
. scripts/release-names.env
nested_version=$(cat VERSION)
export NESTED_TRACE="$nested_work/trace"
export GIT_AUTHOR_NAME=test GIT_AUTHOR_EMAIL=test@example.com
export GIT_COMMITTER_NAME=test GIT_COMMITTER_EMAIL=test@example.com

nested_fail() {
    echo "Nested checkout: $1" >&2
    [ ! -f "$nested_work/out" ] || tail -40 "$nested_work/out" >&2
    exit 1
}
# The last command's output, and what the stubs recorded, hold a line.
nested_said() { grep -q -- "$1" "$nested_work/out" || nested_fail "expected output: $1"; }
nested_traced() { grep -q -- "$1" "$NESTED_TRACE" || nested_fail "expected a call: $1"; }
# Each command starts with an empty trace, from the folder's root.
nested_run() {
    : > "$NESTED_TRACE"
    (cd "$nested_root" && "$@") > "$nested_work/out" 2>&1
}
nested_git() { git -C "$nested_outer" -c commit.gpgsign=false "$@"; }
nested_commit() {
    nested_git add --all
    nested_git commit --quiet --message "$1"
}

mkdir -p "$nested_root" "$nested_work/bin"
nested_git init --quiet --initial-branch=pipelines-history
git ls-files -z --cached --others --exclude-standard | tar --null -T - -cf - |
    tar -xf - -C "$nested_root"
# Compose through a stub: it records each call, with the number of files in
# the folders that git archive filled.
cat > "$nested_root/scripts/run_context.py" <<'PYTHON'
"""A stand-in for Compose that records its arguments and folders."""

import os
import sys
from pathlib import Path


def files(folder: str) -> int:
    return sum(path.is_file() for path in Path(folder).rglob("*"))


arguments = sys.argv[1:]
with Path(os.environ["NESTED_TRACE"]).open("a") as trace:
    _ = trace.write(f"compose {' '.join(arguments)}\n")
    _ = trace.write(f"client files {files(os.environ['CLIENT_DIR'])}\n")
    for argument in arguments:
        if argument.endswith(":/base:ro"):
            _ = trace.write(f"base files {files(argument.split(':')[0])}\n")
if "--images" in arguments:
    print("stub-image")
PYTHON
cat > "$nested_work/bin/docker" <<'DOCKER'
#!/bin/sh
echo "docker $*" >> "$NESTED_TRACE"
case "$1 $2" in
    # Every release image exists, built from the release's commit.
    "image inspect") printf '%s\n' "$NESTED_REVISION" ;;
    # The rehearsal's first image, from the previous release's exported files.
    "build --quiet")
        for docker_context; do :; done
        find "$docker_context" -type f | sed "s|^$docker_context|context |" >> "$NESTED_TRACE"
        exit 1
        ;;
    "run --rm") exit 1 ;;
esac
DOCKER
cat > "$nested_work/bin/uv" <<'UV'
#!/bin/sh
echo "uv $* in $UV_PROJECT_ENVIRONMENT" >> "$NESTED_TRACE"
UV
chmod +x "$nested_work/bin/docker" "$nested_work/bin/uv"
nested_commit 'The last release before the move'
nested_git tag "$RELEASE_TAG_PREFIX$nested_version"
NESTED_REVISION=$(nested_git rev-parse HEAD)
export NESTED_REVISION
nested_git checkout --quiet --orphan main
nested_git rm -r --force --quiet .
echo 9.9.9 > "$nested_outer/VERSION"
printf '# Changelog\n\n## Unreleased\n\n## 9.9.9\n\n- Outer.\n' > "$nested_outer/CHANGELOG.md"
nested_commit 'The outer repository'
nested_git tag v9.9.9
nested_git merge --quiet --no-ff --allow-unrelated-histories \
    --message 'Import the folder' pipelines-history

nested_path=$nested_work/bin:$PATH
unset CI ANALYTICS_PROJECT ANALYTICS_ENV_FILE CLIENT_DIR
export HEAVY_CHECKS_QUEUED=1 DOCKER_SOCKET_GID=0

# The stack is named after the checkout, not after this folder.
nested_run ./scripts/platform local config || nested_fail 'config failed'
nested_traced '--project-name analytics-my-checkout '
nested_run env ANALYTICS_PROJECT=chosen ./scripts/platform local config ||
    nested_fail 'config with a chosen name failed'
nested_traced '--project-name chosen '

# At the import, a base without this folder runs every dbt test, since there
# is no project to compare with.
nested_check() {
    nested_run env PATH="$nested_path" ./scripts/platform local check "$@" --no-build
}
nested_check transformations --base HEAD^ || nested_fail 'the check of the import failed'
nested_said 'Checking packages: transformations; dbt tests: all'
# A change outside this folder needs no check.
echo changed > "$nested_outer/outside.txt"
nested_check --base HEAD || nested_fail 'the check of an outside change failed'
nested_said 'Checking packages: none; dbt tests: none'
nested_commit 'An outside change'
# A changed model is compared with the base's project.
nested_model=$(cd "$nested_root" && git ls-files 'packages/transformations/dbt/models/*.sql' | head -1)
echo '-- changed' >> "$nested_root/$nested_model"
nested_check transformations --base HEAD || nested_fail 'the check of a model failed'
nested_said 'dbt tests: changed'
nested_traced '^base files [1-9][0-9][0-9]'
nested_commit 'A changed model'

# The rehearsal starts from the last release's tag and its files, and stops
# at the stub's build of the client image.
if nested_run env PATH="$nested_path" ./scripts/platform local upgrade; then
    nested_fail 'the rehearsal passed its stopping point'
fi
nested_said "Rehearsing an upgrade from toolkit $nested_version ($NESTED_REVISION)"
nested_said "Toolkit $nested_version images already exist"
nested_traced '^context /client.yaml'
# The record of raw schema names is compared with that release's.
nested_names=$nested_root/packages/ingestion/tests/fixtures/raw_schema_names.json
echo '{}' > "$nested_names"
if nested_run env PATH="$nested_path" ./scripts/platform local upgrade; then
    nested_fail 'the rehearsal passed without its raw schema names'
fi
nested_said 'no longer lists raw schemas'
nested_git restore "$nested_names"

# The storage drill runs the sample client from an export of this commit.
if nested_run env PATH="$nested_path" ./scripts/platform local lake-storage; then
    nested_fail 'the storage drill passed its stopping point'
fi
nested_traced '^client files [1-9]'

# A release made here passes the release check, from the last one's tag.
awk '{ print } /^## Unreleased$/ { print "\n- Fix: made up. Upgrade step: none." }' \
    "$nested_root/CHANGELOG.md" > "$nested_work/changelog"
cp "$nested_work/changelog" "$nested_root/CHANGELOG.md"
nested_run python3 scripts/release.py --cut "$nested_work/notes" || nested_fail 'the release failed'
nested_next=$(cat "$nested_work/out")
nested_commit "Release $nested_next"
nested_git tag "$RELEASE_TAG_PREFIX$nested_next"
[ "$(cat "$nested_outer/VERSION")" = 9.9.9 ] || nested_fail "the release changed the outer VERSION"
nested_run python3 scripts/ci_docs.py "$NESTED_REVISION" HEAD || nested_fail 'the release check failed'
# On that release, the rehearsal starts from the one before it, also after a
# change outside this folder. A later change here starts from that release.
nested_rehearses_from() {
    ! nested_run env PATH="$nested_path" ./scripts/platform local upgrade ||
        nested_fail 'the rehearsal passed its stopping point'
    nested_said "Rehearsing an upgrade from toolkit $1 "
}
nested_rehearses_from "$nested_version"
echo later > "$nested_outer/outside.txt"
nested_commit 'Another outside change'
nested_rehearses_from "$nested_version"
echo new > "$nested_root/new-file"
nested_rehearses_from "$nested_next"
rm "$nested_root/new-file"
echo '-- changed again' >> "$nested_root/$nested_model"
nested_rehearses_from "$nested_next"
nested_git restore "$nested_root/$nested_model"

# Worktree setup prepares this folder from the same folder of the primary
# checkout, wherever it is started.
nested_git worktree add --quiet "$nested_work/worktree"
echo 'LOCAL=1' > "$nested_root/deploy/compose/.env.local"
: > "$NESTED_TRACE"
(cd "$nested_work/worktree" &&
    PATH="$nested_path" sh pipelines/scripts/worktree-setup.sh "$nested_outer") > "$nested_work/out" 2>&1 ||
    nested_fail 'worktree setup failed'
cmp -s "$nested_root/deploy/compose/.env.local" \
    "$nested_work/worktree/pipelines/deploy/compose/.env.local" || nested_fail 'no env file copied'
nested_traced "packages/ingestion --locked in $nested_work/worktree/pipelines/packages/ingestion/.venv"

# The commit hook reads this folder's staged files, in a linked worktree too,
# where Git names its folder to the hook.
printf '#!/bin/sh\nexit 0\n' > "$nested_work/bin/gitleaks"
chmod +x "$nested_work/bin/gitleaks"
nested_git config core.hooksPath pipelines/.githooks
echo 1 > "$nested_work/worktree/pipelines/data.csv"
echo 1 > "$nested_work/worktree/data.csv"
git -C "$nested_work/worktree" add --all
if PATH="$nested_path" git -C "$nested_work/worktree" commit --message data > "$nested_work/out" 2>&1; then
    nested_fail 'the commit hook accepted a data file'
fi
nested_said '^staged files: data.csv is a data file'
[ "$(grep -c 'is a data file' "$nested_work/out")" -eq 1 ] || nested_fail 'the hook read files outside this folder'
echo 'The scripts work in a folder of another repository.'
