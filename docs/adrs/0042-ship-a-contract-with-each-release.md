# 0042: Ship a contract with each release

Date: 2026-11-17

## Status

Accepted by the owner on 2026-11-17. The major-version rule is amended by
[0076](0076-reserve-major-versions-for-shape-changes.md).

## Context

A client repository pins a toolkit version
([0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md)) and
builds its own models and tools on the toolkit. Until now nothing said which
parts of the toolkit a client may build on. Anything could be read as a
promise: a raw table, an internal job, an evidence column.

Clients read staging models, published coverage, `client.yaml` and the
secrets folder. Tools outside the toolkit also start loads through Dagster's
API, and nothing told them which jobs are meant for that.

## Decision

Every release ships `contract.json`, the list of what a user of the toolkit
may rely on. It holds:

| Part | What it lists |
| --- | --- |
| `staging` | Every staging model with its columns and their types |
| `coverage` | The schema, name and columns of the coverage relation ([0041](0041-publish-source-coverage-from-ingestion.md)) |
| `startable_jobs` | The tag, and by source the jobs that carry it, with each run setting's type and whether it is required |
| `client_yaml` | Every setting `client.yaml` accepts, the cadences and each source's lane |
| `secrets_folder` | The folder and each source's settings file |

- Raw tables are not in it. Staging is what users read; raw tables may change
  with the source.
- Each package keeps a reviewed record of its part, and a test keeps the
  record equal to the code. `scripts/contract.py` joins the records, and a
  check fails when `contract.json` differs from them. A change to the contract
  is therefore a visible diff in review.
- The file is in the repository at the release commit and in every toolkit
  image at `/opt/analytics/contract.json`. The release command refuses a
  commit without one.
- From the first version a client pins, a change that removes or changes an
  entry is a major version with a CHANGELOG entry. Adding an entry is not
  breaking. Until that first version, a breaking change still gets a
  CHANGELOG entry.

A job that a person or an outside tool may start by hand carries the tag
`analytics/startable: "true"`. It is a load that is safe to repeat, with a
description and described run settings, all of which Dagster's API reports. A
source that `client.yaml` does not list registers no job, so it has no
startable one. Reconciliation, history and trial jobs carry no tag:
reconciliation marks or purges records, a history load needs a partition, and
a trial is a development tool. They can still be launched in Dagster.

## Consequences

- A client can compare the contract of the version it pins with the next one
  and see what would break before it upgrades.
- Staging columns must all declare a type. They do today; a new one without a
  type fails the transformations check.
- A contract change takes two steps: regenerate the package's record, then
  `contract.json`. Both are one command each.
- The check proves the file matches the code. It does not yet decide whether
  a change is breaking; a reviewer does, from the diff.
- The rule about major versions departs from "make breaking changes freely"
  in the agent instructions' current stage. That stage ends with the first
  client; this record says what holds from then.

## Addendum: 2026-12-08

The owner decided that a confirmed preparation job may also carry the tag.
`lake_move` and `lake_rollback`
([ADR 0087](0087-relocate-ducklake-files-under-a-writer-hold.md)) copy and verify
a lake's files at the other storage location. They change nothing a reader or
a load uses, repeat safely, and refuse to run until their `confirm` setting is
true. A client has them only when it sets `DUCKLAKE_MOVE_BUCKET`, so the
contract's fixture client does not load them; a test of their own holds them
to a description and described run settings.
