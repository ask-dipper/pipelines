# 0038: Serve each client from DuckLake or Snowflake

Date: 2026-11-12

## Status

Accepted by the owner on 2026-11-12.
Amended by [0096](0096-add-motherduck-as-a-serving-warehouse.md), which adds
MotherDuck back as a third serving warehouse.
Supersedes [0031](0031-serve-each-client-from-motherduck-or-snowflake.md).
Keeps 0031's target isolation rules and its replacement of the Snowflake
serving target in [0028](0028-develop-locally-before-shared-snowflake-release.md).

## Context

0031 made MotherDuck the default warehouse for brands without Snowflake, so
they would pay only for usage. MotherDuck is still a hosted vendor with its own
account, token and bill, and its data lives outside the brand's server.

The owner wants the low-cost option to be open and under the brand's control.
A DuckDB file on the brand's server is free, but DuckDB allows one writer at a
time. Dagster runs several loaders and dbt builds at once, so they would block
each other on one file.

DuckLake is an open table format from the DuckDB project. It keeps table
metadata in a SQL catalog database and table data in Parquet files. With a
Postgres catalog, several processes can read and write the same lake at once.
It uses DuckDB's SQL dialect. dlt has a `ducklake` destination, and dbt-duckdb
attaches a DuckLake as a database. The brand's server already needs Postgres
for Dagster.

## Decision

Each client serves from exactly one warehouse, chosen by `warehouse` in its
`client.yaml`:

| Warehouse | When to use it |
| --- | --- |
| `ducklake` | Default for new clients |
| `snowflake` | The client already runs Snowflake or needs its features |

Local development and offline checks use DuckDB files in both cases, under
0028 and [0029](0029-load-every-source-into-local-duckdb.md).

Targets per client:

| Target | Backend | Purpose |
| --- | --- | --- |
| Local | DuckDB files and fixtures | Development and offline checks |
| Development | A separate DuckLake catalog database and data folder, or a separate Snowflake database | Checks against the real warehouse before upgrades |
| Production | The client's production lake or Snowflake database | Scheduled loads and models |

A DuckLake has a Postgres catalog and an absolute data folder on the server.
Loaders and dbt both attach it as `lake`, with Postgres metadata schema `lake`.
The catalog password comes from a mounted file and reaches libpq through
`PGPASSWORD`; it never appears in an attach string, because DuckDB repeats
that string in connection errors. Object storage for the data folder is a later
decision.

dlt and dbt select the warehouse from `client.yaml` and the environment only.
Loaders do not hard-code a destination. Keep one set of models; isolate
Snowflake differences in adapter-dispatched macros and test models on DuckDB
and Snowflake. DuckLake runs on the DuckDB adapter, so it needs a live check
against a Postgres catalog, not a separate dialect.

## Consequences

- Brands without Snowflake pay for no warehouse service. Their data stays on
  their server in an open format.
- The Postgres catalog and the Parquet folder together are the warehouse. Both
  need backups, and a restore must bring back both at the same point in time.
- Container images need the DuckDB `ducklake` and `postgres` extensions
  available at run time.
- A data folder on local disk ties the lake to one server until object storage
  is chosen.
- DuckLake is younger than Snowflake. Its catalog format can change between
  releases, so toolkit upgrades must test catalog migration.
- MotherDuck support leaves the toolkit.
