#!/bin/sh
# Prepare the checkout this script is in; the argument is the primary checkout.
set -eu

if [ "$#" -ne 1 ] || [ ! -d "$1" ]; then
    echo 'Usage: sh scripts/worktree-setup.sh /path/to/primary-checkout' >&2
    exit 2
fi
setup_primary=$(CDPATH='' cd -- "$1" && pwd)
CDPATH='' cd -- "$(dirname -- "$0")/.."
setup_destination=$(pwd -P)
# This tree may be a folder of the checkout, the same one in each.
setup_primary="$setup_primary/$(git rev-parse --show-prefix)"
if ! command -v uv >/dev/null 2>&1; then
    echo 'Worktree setup requires uv on PATH' >&2
    exit 2
fi

# Copy only the local stack's env file: no remote credentials or runtime state.
setup_env=deploy/compose/.env.local
setup_source="$setup_primary$setup_env"
setup_target="$setup_destination/$setup_env"
if [ -f "$setup_source" ] && [ ! -e "$setup_target" ] && [ ! -L "$setup_target" ]; then
    # Reject symlinks so the local file cannot point at a remote env file.
    if [ -L "$setup_source" ]; then
        echo "Refusing to copy symlinked env file: $setup_env" >&2
        exit 2
    fi
    (umask 077; cp "$setup_source" "$setup_target")
    chmod 600 "$setup_target"
    printf 'Copied %s\n' "$setup_env"
fi

# Override inherited environment locations; every checkout owns its dependencies.
# Every project is found by its pyproject.toml, so a new one needs no line here.
for setup_project in packages/*/pyproject.toml packages/*/*/pyproject.toml \
    deploy/*/pyproject.toml; do
    setup_project=${setup_project%/pyproject.toml}
    UV_PROJECT_ENVIRONMENT="$setup_destination/$setup_project/.venv" \
        uv sync --project "$setup_project" --locked
done
echo 'Worktree development dependencies ready'
