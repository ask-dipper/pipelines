# 0041: Publish source coverage from ingestion

Date: 2026-11-16

## Status

Amended by [0061](0061-delete-data-through-named-jobs.md), which deletes a
source's coverage records with its data, so its coverage goes back to unknown.
Accepted by the owner on 2026-11-17.

## Context

Whoever reads the warehouse needs to know how current each source's data is.
The newest row's time does not say: a quiet shop has old rows and complete
data. The time a run finished does not say either: a run can finish while it
is still catching up on history.

Each source already records what its runs covered, but in its own shape: a
window per run for the Shopify load cycle, a row per day for Shopify reports,
a covered day in dlt state for daily reports, an evidence row per capture for
snapshots. A reader would need to know every shape, and the rules for reading
each one are ingestion's
([freshness ownership](../../engineering-standards.md#freshness-ownership)).

[0039](0039-focus-the-toolkit-on-source-pipelines.md) keeps freshness targets
out of the toolkit. This record does not change that: coverage is evidence of
what loaded, not a promise of how current data will be.

## Decision

Ingestion publishes one relation, `pipelines.coverage`, in the warehouse
beside the raw data, with one row per source.

| Column | Meaning |
| --- | --- |
| `source` | The source, such as `shopify.orders`: the system, then what is loaded from it when the system has several sources |
| `complete_until` | UTC instant. Every change the source made before it is loaded: the [source coverage cutoff](../../GLOSSARY.md) |
| `recorded_at` | UTC instant the source last published |

- Each source states its own claim, by one of three rules. A load that reads
  the source in full claims the instant its read started. A load that reads a
  window of change times claims the window's end, less any lag the source
  needs before a change can be read. A load of whole days claims the end of
  the last day it holds in full, and never more than the instant its read
  started.
- A source publishes only after the loads the claim describes have completed,
  and never while a load package is pending. A record therefore never claims
  data that is not there. A run that fails after its load leaves the previous
  record, which claims less.
- A source's row only moves forward. Rereading an older window changes
  nothing.
- `pipelines.coverage` is a view. Each publish appends one row to
  `pipelines.coverage_records`, and the view shows the furthest claim per
  source. Readers rely on the view only.
- A record the source cannot make truthfully is not made.
- Coverage says a window was read whole, not that every record in it parsed.
  A record that failed to parse, such as a rejected Shopify order, does not
  hold coverage back. The source's own check reports it: one bad record
  should not make everything read from the source look stale.
- The record says nothing about history before the source's configured start.

The record is written after the load, not inside it. A
dlt load is not one transaction on DuckLake or Snowflake: each table's job
commits on its own and `_dlt_loads` marks the end. Each source also loads its
own dataset, and one dlt load cannot write a second one. Writing after the
load keeps the guarantee that matters, in the safe direction.

The records are append-only because sources publish at the same time. A
first design updated one row per source in place; on a DuckLake with a
Postgres catalog, two sources publishing together failed with a transaction
conflict. Appends do not conflict, and a view of the furthest claim cannot
move backwards.

## Consequences

- A reader needs one table and no knowledge of how any source loads.
- Every source needs a truthful claim. A source that cannot make one, such as
  one run by hand over windows that may leave gaps, publishes nothing, and a
  reader sees no row for it.
- A source with an open rejected record still shows current coverage. A
  reader who needs to know about rejects reads the source's check.
- Coverage describes what loaded into raw. Models built on it by a later dbt
  run can be older than the coverage says until that run succeeds.
- The records grow by one small row per run. Nothing prunes them yet.
- On the local target each source has its own DuckDB file, so each file holds
  its own `pipelines.coverage` with that source's rows.
- Shown on local DuckDB, on a DuckLake with a file catalog, and by hand on a
  DuckLake with a Postgres catalog under concurrent sources. Not yet run on
  Snowflake.
- The view is something users rely on, so a change to its name or columns is
  a breaking change once the toolkit has a released contract.
