# 0041: Publish source coverage from ingestion

Date: 2026-11-16

## Status

Proposed. The owner decided on 2026-11-16 that the toolkit publishes
coverage; the design below awaits the owner's review.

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

Ingestion publishes one table, `pipelines.coverage`, in the warehouse beside
the raw data, with one row per source.

| Column | Meaning |
| --- | --- |
| `source` | The source, such as `shopify.orders`: the system, then what is loaded from it when the system has several sources |
| `complete_until` | UTC instant. Every change the source made before it is loaded: the [source coverage cutoff](../../GLOSSARY.md) |
| `recorded_at` | UTC instant the row was last written |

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
- A record only moves forward. Rereading an older window changes nothing.
- A record the source cannot make truthfully is not made. A change that failed
  to load, such as a rejected Shopify order, holds the record at that change's
  time until it loads or is resolved.
- The record says nothing about history before the source's configured start.

The record is written in its own transaction after the load, not inside it. A
dlt load is not one transaction on DuckLake or Snowflake: each table's job
commits on its own and `_dlt_loads` marks the end. Each source also loads its
own dataset, and one dlt load cannot write a second one. Writing after the
load keeps the guarantee that matters, in the safe direction.

## Consequences

- A reader needs one table and no knowledge of how any source loads.
- Every source needs a truthful claim. A source that cannot make one, such as
  one run by hand over windows that may leave gaps, publishes nothing, and a
  reader sees no row for it.
- One broken record holds a whole source's coverage back. That is the honest
  reading, and the source's own check already reports the broken record.
- Sources that load at the same time write the same table. Each writes only
  its own row, in a short transaction.
- On the local target each source has its own DuckDB file, so each file holds
  its own `pipelines.coverage` with that source's rows.
- The table is something users rely on, so a change to its name or columns is
  a breaking change once the toolkit has a released contract.
