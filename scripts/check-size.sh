#!/bin/sh
# Hold each file's excess over the size limits within size-limits.json
# (scripts/check_size.py). The pinned Ruff measures function complexity and
# parameters with the stricter limits only; --tighten lowers allowances the
# code no longer needs.
set -eu

# shellcheck source=scripts/pinned-tools.sh
. scripts/pinned-tools.sh
# --isolated reads no ruff.toml, so its looser complexity limit and per-file
# ignores do not apply. Ruff skips .gitignore'd files; check_size.py keeps only
# tracked ones.
pinned ruff "$(version ruff)" check --isolated --quiet --exit-zero \
    --select C901,PLR0913 \
    --config 'lint.mccabe.max-complexity = 10' \
    --config 'lint.pylint.max-args = 4' \
    --output-format json . |
    python3 scripts/check_size.py "$@"
