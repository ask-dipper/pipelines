# 0094: Reuse DuckLake Parquet blocks between dbt runs

Date: 2026-12-14

## Status

Accepted. Extends
[0084](0084-store-ducklake-data-in-a-bucket.md).
[0095](0095-share-ducklake-blocks-between-loads-and-builds.md) extends this cache to loads.

## Context

Each dbt run starts in a new container. DuckDB's memory caches do not survive
it, so a test can fetch the same Parquet ranges on every load. Copying a whole
bucket to the host would need room for the entire lake and a second mechanism
to track which data and delete files are current.

## Decision

Keep the catalog and bucket authoritative. In the transformations image,
install the signed `cache_httpfs` extension with DuckDB. For bucket-backed
dbt connections, cache blocks of DuckLake's immutable, uniquely named data
and delete files only under the configured prefix. Do not cache listings or
save a catalog locally. Use the existing stack-private working volume and
separate directories by environment, endpoint, region, access identity and
lake root. Do not store credentials in directory names.

Target 8 GiB across identities by setting the extension's free-space floor
when a connection opens. Leave at least 5% of the disk free for other work.
Remove blocks idle for a day at connection time. If storage is unavailable
at setup, keep the ordinary bucket connection.

## Consequences

The working volume now holds client data even when the lake is remote.
Protect it and clear the cache on restore or immediate erasure. Disk usage
can vary with concurrent writes and other users of the filesystem. Cold
reads, new files and misses still cost bucket requests. The
[storage rehearsal](../../scripts/platform.d/lake-storage.sh) checks a warm
read from a new container and visibility of inserts and deletes. Neither
a backup nor a successful read requires a copy of the cache.
