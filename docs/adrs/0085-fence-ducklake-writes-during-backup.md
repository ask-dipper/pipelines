# 0085: Fence DuckLake writes while backing up the warehouse

Date: 2026-12-06

## Status

Accepted for Pipelines #294.

## Context

The PostgreSQL catalog carries snapshots, schema history and inlined records.
A retained snapshot may read Parquet data and deletion files produced long
before that snapshot. Maintenance can expire the referenced files. Pausing
schedules alone still allows a queued job or a direct dbt build to write.

## Decision

Use one PostgreSQL cluster and one dedicated writer login per client stack.
Persist the backup owner and disable the writer login in a single transaction.
Drain connections before inventory and hold the fence through verification.
The reader role stays available. A process that loses its connection leaves
the fence in place. Recovery requires the owner ID and an exclusive session
lock. All writers including direct dbt must use the standard writer login.

Copy the full catalog and all catalog-referenced relative files to a dedicated
S3 backup bucket. Publish a completion record after verifying the uploaded
bytes. Restore into an isolated database and a new data directory. Publish the
restored database only after replacing its data root and clearing the old
catalog's maintenance deletion queue.

## Consequences

The write pause scales with the size of the retained warehouse and storage
bandwidth. Size the maintenance window using the client's measurements.
The backup bucket is a trusted recovery source. The host and its privileged
operators belong to the trusted computing base. Back up Dagster state,
settings, client code and credentials separately for full host recovery.
See the [operator runbook](../lake-backup.md).
