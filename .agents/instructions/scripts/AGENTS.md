# Shared scripts agent instructions

Scope: `scripts/`. Inherit the root and parent-folder agent instructions.

Owns shared validation scripts and container lifecycle helpers.
Read the callers before changing a script and preserve per-package execution context.

## Platform commands

`scripts/platform <target> <command> [arguments]` is the single entry point for
local, CI, and deployment operations; `scripts/platform help` lists commands.

- Add each command as `scripts/platform.d/<command>.sh`. The file name is the
  command name. Start it with `# shellcheck shell=sh`, a `# summary:` line, and a
  `# targets:` line listing the targets it supports.
- The dispatcher resolves the target environment and rejects targets a command
  does not list. Keep target validation and environment resolution in the
  dispatcher; do not repeat them in command files.
- Command files are sourced by the dispatcher. Use the `compose` function so
  commands use the target's Compose files, env file, and project name. Arguments
  after the command name are available as `"$@"`.
- Add a command when it encodes ordering, safety rules, or target knowledge.
  Use `scripts/platform <target> compose ...` for plain Compose operations.
- Keep scripts POSIX `sh` and ShellCheck-clean; CI runs ShellCheck on `scripts/`.
- This tree may be a folder of a larger repository with its own `VERSION` and
  tags. Read a commit's file as `REV:./file`, list changes with `--relative`,
  and archive with `git archive REV path`: `REV:./folder` archives nothing and
  still exits 0. `test-nested-checkout.sh` runs the scripts that way.

## Other scripts

- `release-names.env` holds the release tag's prefix, the nightly tag and the
  workflow's file name. Read them from there.
- `ci_docs.py` classifies a diff into required check lanes, checks documentation
  links and instruction symlinks, and fails a `contract.json` change that leaves
  `CHANGELOG.md` untouched. `test_ci_docs.py` covers it.
- `check-python.sh` is the per-package Python gate run inside check images;
  it also fails an import its package does not declare.
  `check-scripts.sh` and `validate-scripts.sh` lint and test the shared scripts.
  `check-versions.sh` checks version pins and each project's `[tool.uv]` table.
  `check-scripts.sh` also runs the duplicate-code check over each package's source.
- `check_suppressions.py` fails a suppression comment that names no rule or gives
  no reason, and holds each file's suppression count within `suppressions.json`
  (`--tighten` lowers allowances); `platform ci check` runs it.
- `check-size.sh` runs the pinned Ruff and `check_size.py` to hold each file's
  excess over the size limits within `size-limits.json` (`--tighten` lowers
  allowances); `platform ci check` runs it. `pinned-tools.sh` holds the
  pinned-tool helpers it shares with `check-scripts.sh`.
- `agents_md.py` holds every `AGENTS.md` to 80 lines and checks the
  `CLAUDE.md` link beside each folder's guide; `platform ci check` runs it.
- `uncollected_tests.py` fails a tracked test-named file that no test run
  collects; `platform ci check` runs it. `validate-scripts.sh` discovers every
  `scripts/test_*.py` with unittest and runs every `scripts/test-*.sh`, so name
  script tests that way and keep them directly in `scripts/`.
- `client_identifiers.py` fails a tracked file that names a client listed, as
  a SHA-256, in `client-identifiers.sha256` (`--add` reads a new one from
  standard input); `platform ci check` and the commit hook run it.
- `run_tag_spellings.py` fails a run tag that package or control-plane code
  spells outside `run_tags.py`; `platform ci check` runs it.
- `staged_files.py` blocks staged data files and files over 500 KB; the
  `.githooks/pre-commit` hook runs it after gitleaks.
- `run_context.py` renders Dagster run-container context from resolved Compose
  configuration. `test_run_context.py` covers it.
- `queue.sh` runs one heavy command at a time on a developer machine, sharing
  its lock file with Dipper's copy; the dispatcher puts `check` and `verify`
  in it outside CI. It runs them at low priority, after `active_runs.py`
  waits for the machine's Dagster runs and one-off load or dbt containers
  (`deploy/compose/README.md`). It groups the command with `setsid` on Linux,
  since `set -m` needs a terminal, and signals a group as `kill -TERM "-$pid"`
  (dash rejects `kill --`). `test-queue.sh` and `test_active_runs.py` cover them.
- `container-entrypoint.sh` is the container entrypoint
  (`test-container-entrypoint.sh` covers it), `worktree-setup.sh` prepares a
  new worktree, and `test-release.sh` covers `platform.d/release.sh`.
