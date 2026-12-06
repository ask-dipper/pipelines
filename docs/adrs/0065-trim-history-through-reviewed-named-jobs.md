# 0065: Trim source history without turning the source off

Date: 2026-11-30

## Status

Accepted for the first Shopify history trims. Extends [0061](0061-delete-data-through-named-jobs.md).

## Decision

`source_history_trim` previews and applies a cutoff by source name and date. It never accepts
warehouse identifiers or SQL. It supports Shopify Orders and the daily sessions, landing pages,
and inventory history reports on DuckDB and DuckLake. Whole-source snapshots are not supported.

A preview records the client commit and rows affected by table without changing active data. The
companion `dbt_history_trim_check` parses that same committed project. It refuses downstream
snapshots and models that can leave earlier rows behind after an ordinary rebuild. Pipelines only
applies an unexpired preview and a matching successful project check under the source's exclusive
resource. It refuses outstanding runs, backfills and unfinished dlt packages. The apply run and
its preview share the source, the cutoff and the reviewed client commit, and the project check
names that same source and commit. No tag says who started a run: a caller asserts that tag
about itself, so it proves nothing, and a person running Pipelines alone would have to invent it.

The caller sets `retain_from` in the committed source block, and advances `history_start` only
when necessary. The apply job verifies that transition against the reviewed commit. A load whose
retention settings are stale, or which has no matching deletion receipt, cannot write. Dagster's
partition range determines which days are presently available, without erasing earlier run or
asset events. The source coverage end still describes completeness within the retained range.

Orders use the reporting-zone day of their processing time, with creation time as the fallback.
Update windows still describe when Shopify last changed an order. Reports use their own shop
calendar and are eligible only when it matches the configured reporting time zone. A transaction
removes the reviewed active rows and writes their deletion receipt together. Rows are chosen by
date in the warehouse, without asking Shopify: the order ID list loses the IDs of the removed
orders, and IDs of orders that never loaded wait for the next load to replace the list. A failed
transaction leaves both data and receipt untouched.

The caller starts one linked `dbt_build` when the receipt is available. The general build sensor
ignores the maintenance job, including previews. Repeating the reporting build does not repeat
the deletion. Older DuckLake snapshots and backups are outside this job's scope.

Amended 2026-12-06: a run holds the source's exclusive resource by the rule
[0061](0061-delete-data-through-named-jobs.md) now states for every job that
writes a source's data. A run started without the tag takes it and refuses
the source's queued runs too, so a caller no longer sets it, and
`contract.json` lists the sources the job trims without their tags.
