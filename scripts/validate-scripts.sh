#!/bin/sh
# Shared offline validation used by platform ci verify.
# Run from the repository root.
set -eu

shellcheck scripts/platform scripts/platform.d/*.sh scripts/*.sh \
    .githooks/pre-commit examples/sample-client/check
# Every symlink in the checkout must resolve, not only documentation links.
# (BSD find has no -xtype.)
broken_links=$(find . -type l -not -path './.git/*' ! -exec test -e {} \; -print)
if [ -n "$broken_links" ]; then
    printf 'Broken symlinks:\n%s\n' "$broken_links" >&2
    exit 1
fi
sh scripts/check-scripts.sh
sh scripts/check-versions.sh
# Every scripts/test_*.py; scripts/uncollected_tests.py relies on this.
python3 -m unittest discover -s scripts -p 'test_*.py'
# Every scripts/test-*.sh, so a new one runs without being listed here.
for script_test in scripts/test-*.sh; do
    sh "$script_test"
done
