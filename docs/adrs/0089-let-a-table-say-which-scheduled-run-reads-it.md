# 0089: Let a table say which scheduled run reads it

Date: 2026-12-10

## Status

Proposed, awaiting the owner's acceptance. It implements the shape of issue
#341, which the owner asked to be built on 2026-12-10. Amends
[0077](0077-pair-source-refreshes-with-described-audit-schedules.md), which
has the daily audit read every non-weekly table and the weekly audit read
only slow snapshots and rereads.

## Context

Under 0077 the reference consumer decided which scheduled run reads a table
from the table's kind and from lists on the source's declaration. By the
time three sources needed a per-table answer the declaration had four
fields for it: `weekly` (snapshot names), `weekly_rereads` (windowed names
and days), `daily` (windowed names) and `prune_weekly` (a flag for one rule).
Each new case had added a field, and two things still could not be said:

- A windowed table could wait for the daily audit but not for the weekly
  one. The only way to load one weekly was a source of its own, with its own
  `client.yaml` block, dataset and dbt folder.
- Only one rule, "every snapshot that prunes", could choose tables from a
  manifest known after the loader returns it, as a SQL connection's
  `<table>_keys` are. Five declarations still listed such tables by name.

## Decision

- A declaration has one field, `reads`: rules that each give the **fastest
  scheduled run that reads some tables**, `refresh`, `daily` or `weekly`,
  and optionally `weekly_days`. A rule names its tables or tests each table
  of the manifest (`kit.reads.prunes`). A table no rule covers is read by
  the refresh. A table covered by two rules, or a name not in the manifest,
  is refused when definitions load.
- The consumer resolves the rules against the manifest after the loader
  returns it (`table_slots`), and `Plan` carries the result. Sources still
  hold no schedules ([0058](0058-sources-are-orchestrator-agnostic.md)):
  `reads` is plain data on the declaration.
- `daily`: a refresh faster than daily leaves the table out; the daily audit
  and a daily or weekly refresh read it. Only a windowed table takes it,
  since a faster refresh reads no snapshot anyway.
- `weekly`: only the weekly audit reads the table. A snapshot is read in
  full. A windowed table is read over `weekly_days` before the current day,
  a week when unset, or from the last day it loaded when a missed Sunday
  left that further back.
- `weekly_days` on a table a faster run also reads has the weekly audit read
  it again over those days, for late data that outlasts `rerun_days`.
- A source with windowed tables keeps at least one on the refresh.
- Coverage: a table on the daily slot holds the source's claim back to its
  last read, as a daily snapshot does. A table on the weekly slot, windowed
  or not, never holds it back and takes no part in a refresh's recovery; its
  own materializations say how old it is.
- A table's own `schedule` in `client.yaml`
  ([0081](0081-give-each-google-sheets-tab-its-own-job.md)) may time only the
  audits that table has: none for a snapshot, and no weekly one for a
  windowed table with `prune_deletes` off.

## Consequences

- Moving a table to a slower run is one line in its connector's folder. No
  schedule name, job name or asset key changes.
- A new pruning snapshot joins the weekly audit without being listed, where
  its source declares the `prunes` rule.
- A windowed table on the weekly slot can be up to a week old while the
  source's coverage says the source is current. A consumer that needs that
  table's age reads its own asset.
- A run started by hand without days reads a weekly windowed table over the
  span the other tables set, so it does not refuse because that table is
  days behind.
- `SourceDeclaration.weekly`, `weekly_rereads`, `daily` and `prune_weekly`,
  and the same fields of `Plan`, are gone.

## Alternatives considered

- **Keep one field per case.** Rejected: four fields already, each refusing
  combinations the next case needed.
- **Give a slow table a source of its own.** Rejected: a second block,
  dataset and dbt folder for one table, and a client must turn on two
  sources to get one object's data.
- **Let a weekly windowed table hold coverage back.** Rejected: a source's
  coverage would then advance once a week, hiding how fresh its other
  tables are. 0077 already made this choice for weekly snapshots.
- **Set the slot in `client.yaml`.** Rejected: which run can afford a table
  is a fact about the upstream API, not a client's preference; a client
  still chooses the cadence.
