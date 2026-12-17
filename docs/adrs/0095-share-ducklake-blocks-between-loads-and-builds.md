# 0095: Share DuckLake blocks between loads and builds

Date: 2026-12-14

## Status

Accepted. Extends
[0094](0094-reuse-ducklake-parquet-blocks-between-dbt-runs.md).

## Context

A merge reads earlier rows to find the keys and children it must replace.
As data and delete files accumulate between nightly compactions, even a
small update can fetch hundreds of unchanged blocks. The previous load
or dbt build may already have read them. A cache per source or process
would duplicate those blocks and multiply the disk budget.

## Decision

Mount the stack's existing `working` volume in DuckLake ingestion runs.
Configure the same signed `cache_httpfs` extension on dlt bucket connections
as on dbt connections. Both use the identity from the credentials they
actually attached, the same immutable-file filter and one 8 GiB target
across identities. Neither caches the catalog or listings. Keep sending
writes to the bucket and fall back to direct reads if cache setup fails.

## Consequences

Loads and builds can reuse each other's reads, but can also evict each
other's blocks. Cold reads may request more bytes than uncached reads.
New files and writes still cost requests; this does not replace compaction
or change the merge, schedules or coverage. Stop both loaders and builds
before clearing the cache. The [storage rehearsal](../../scripts/platform.d/lake-storage.sh)
checks that a writer can delete from blocks warmed by dbt and that dbt
sees both deleted and newly inserted rows correctly.
