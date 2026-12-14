# 0084: Store DuckLake data in a bucket

Date: 2026-12-06

## Status

Accepted for Pipelines #293. Resolves the object storage decision left open in
[0038](0038-serve-each-client-from-ducklake-or-snowflake.md).
[0094](0094-reuse-ducklake-parquet-blocks-between-dbt-runs.md) adds a
disposable local read cache to the server's disk requirements.

## Context

A local lake requires enough disk on the server for every Parquet file.
The catalog already lives in Postgres and DuckLake can read Parquet over S3.
Loads, builds, draft checks and maintenance each open their own connections.

## Decision

- For a new lake, choose the default mounted directory or a dedicated
  `s3://bucket/client/prefix/` as `DUCKLAKE_DATA_PATH`. Each prefix component
  starts with a letter, digit, hyphen or underscore. Keep a separate catalog
  per lake. For an existing lake follow the migration in Pipelines #295.
- Use S3 Signature V4, path-style addressing and a regional HTTPS endpoint.
  The synthetic stack uses HTTP on its own network. Providers must implement
  prefix listing with modification times, ranged reads, writes, multipart
  uploads and deletion. The rehearsal exercises rclone's S3 implementation.
  A provider such as Hetzner needs its own same-region timing and access check.
- Mount a JSON object with `endpoint_url`, `region`, `access_key_id`, and
  `secret_access_key` using `DUCKLAKE_S3_SETTINGS_HOST_PATH`. The code
  locations and Dagster runs receive the read-only file at
  `DUCKLAKE_S3_SETTINGS_PATH`. Loads and dbt invocations read it at startup. Each connection creates
  a temporary DuckDB secret scoped to the lake prefix before attaching.
- The Pipelines identity needs prefix listing, read, put, multipart and delete.
  Give Dipper its own identity with list and read on the prefix and its
  read-only catalog role. Enforce access at the provider. Use a separate
  bucket per client where permissions are bucket-wide. A provider must be
  able to deny writes with the reader identity. [Dipper #176](https://github.com/ask-dipper/dipper/issues/176)
- Keep the catalog, cursor identity and snapshot retention policy. Expiry and
  orphan cleanup use the same maximum run duration plus one hour as local
  storage. [ADR 0078](0078-keep-a-week-of-ducklake-history.md)

## Consequences

The server still needs space for Postgres, dlt state, spill files and dbt
artifacts. Measure load and build time with two fresh catalogs and the same
synthetic orders using `scripts/platform local lake-storage`. For a provider,
run the command three times from a host in the same region, passing
`--provider s3://bucket/benchmark/ /path/to/writer.json /path/to/reader.json`. Each run
reports elapsed seconds including Dagster launch, row count, Parquet bytes and
file count. Provider mode leaves the generated benchmark prefix for inspection.

### Synthetic measurements

Each rehearsal used a fresh Postgres catalog for each mode, the same
2,002 Shopify orders, a single Dagster run at a time and the sample client's
dbt project. Elapsed times include the run launch and status polling.

| Test host | Parquet location | Load | dbt build |
| --- | --- | ---: | ---: |
| Cloud, trial 1 | Local Docker volume | 36 s | 68 s |
| Cloud, trial 1 | rclone S3 fixture on the Docker network | 37 s | 65 s |
| Cloud, trial 2 | Local Docker volume | 37 s | 73 s |
| Cloud, trial 2 | rclone S3 fixture on the Docker network | 38 s | 63 s |
| Operator workstation | Local Docker volume | 15 s | 20 s |
| Operator workstation | rclone S3 fixture on the Docker network | 22 s | 23 s |

The stand-in exercises protocol compatibility. Regional provider timings
and enforcement of the provider's read-only policy are tracked in
[Pipelines #298](https://github.com/ask-dipper/pipelines/issues/298).
