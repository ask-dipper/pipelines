#!/bin/sh
# Lint, format-check and strictly type-check the shared Python scripts and the
# control plane's check scripts with the same pinned tools as the packages, and
# fail on duplicated code blocks in every package's source.
# check-concurrency.py imports Dagster, which this host environment lacks, so
# only Ruff checks it here (scripts/pyrightconfig.json lists the typed files).
set -eu

# shellcheck source=scripts/pinned-tools.sh
. scripts/pinned-tools.sh
ruff_version=$(version ruff)
pinned ruff "$ruff_version" check scripts deploy/dagster
pinned ruff "$ruff_version" format --check scripts deploy/dagster
pinned basedpyright "$(version basedpyright)" -p scripts
# Blocks of 12 or more similar lines between two files fail; today's code has
# none. Raise the pin only after reading what the new version reports.
pylint_version=4.1.3
for source in packages/*/src; do
    pinned pylint "$pylint_version" --disable=all --enable=duplicate-code \
        --min-similarity-lines=12 --recursive=y "$source"
done
