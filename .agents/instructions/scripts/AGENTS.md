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

## Other scripts

- `ci_docs.py` classifies a diff into required check lanes and checks documentation
  links and instruction symlinks. `test_ci_docs.py` covers it.
- `check-python.sh` is the per-package Python gate run inside check images.
  `check-scripts.sh` and `validate-scripts.sh` lint and test the shared scripts.
  `check-versions.sh` checks version pins. `check-scripts.sh` also runs the
  duplicate-code check over each package's source.
- `check_suppressions.py` fails a suppression comment that names no rule or gives
  no reason; `platform ci check` runs it and `test_check_suppressions.py` covers it.
- `run_context.py` renders Dagster run-container context from resolved Compose
  configuration. `test_run_context.py` covers it.
- `container-entrypoint.sh` is the container entrypoint. `worktree-setup.sh`
  prepares a new worktree. Each has a `test-*.sh` beside it, as do the platform
  defaults, `check`, `release` and `verify` commands.
