# 0086: Relocate DuckLake files under a writer hold

Date: 2026-12-06

## Status

Accepted for Pipelines #295.

## Context

Existing disk lakes have retained snapshots in a PostgreSQL catalog. A direct
file copy can miss concurrent writes or lose access to historical deletion
files. A disk copy becomes stale as soon as a writer commits on the bucket.

## Decision

Keep the catalog database. Pre-copy all referenced immutable files, pause
launches, fence the standard writer and verify the final inventory under that
hold. Change the global data path and clear the previous root's expiration
queue in a transaction. Persist the operation ID and stage for host retries.
A configured developer action can prepare the copy. Only the deployment host
activates the new location and restores launches after checking the readers
and writer. Use the current catalog and the same verification for rollback.

## Consequences

Verification and query time contribute to the final maintenance window.
Relocation supports relative catalog entries and dedicated storage roots.
Retaining the old volume makes rollback cheaper. Rollback after bucket writes
also needs space for any new retained files. See the [runbook](../lake-move.md).
