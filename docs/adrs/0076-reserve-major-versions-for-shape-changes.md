# 0076: Reserve major versions for shape changes

Date: 2026-12-03

## Status

Accepted by the owner on 2026-12-03. Amends
[0042](0042-ship-a-contract-with-each-release.md): it replaces the rule that
any removed or changed `contract.json` entry is a major version. The rest of
0042 is unchanged. Amended by
[0082](0082-release-every-passing-push-to-main.md): a release of fixes only
raises the last number.

## Context

0042 made every removed or changed `contract.json` entry a major version. The
contract also records values that tune a load, such as `days_per_run`, the
most days one run of a history load takes. Changing Loop Returns from seven
days to four changed an entry, so the rule asked for a major version, though
no client or tool had anything to change. At that rate the major number stops
telling a client which upgrades need work.

## Decision

- **A major version is a change of shape.** A release is a major version when
  it removes, renames or retypes something a user reads by name: a staging
  model or column, a `client.yaml` setting, a settings-file field, a job
  name, a run setting, or a tag. Making an optional setting required counts
  too. Its `CHANGELOG.md` entry starts with "Breaking:" and names the upgrade
  step.
- **Everything else is a minor version.** That includes a new entry, and a
  changed value that tunes behavior, such as `days_per_run` or a default.
- **Every contract change still has a changelog entry.** An entry for a
  changed value says what changed and names its upgrade step, or says there
  is none, without "Breaking:".

## Consequences

- A major version again means a client has something to change before it
  upgrades.
- A consumer must not depend on a tuning value staying the same: it reads the
  value from the contract of the version it runs.
- A reviewer still decides from the diff whether a contract change is a
  change of shape; no check does.
