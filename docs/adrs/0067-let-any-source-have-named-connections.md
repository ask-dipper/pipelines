# 0067: Let any source have named connections

Date: 2026-12-01

## Status

Accepted by the owner on 2026-12-01, after a client needed to load three
VeraCore systems on one host. Extends
[0048](0048-publish-the-shape-of-each-source-block.md).

Its naming and uniqueness rules are superseded by
[0069](0069-give-named-connections-to-connectors.md): a connection belongs
to a connector and loads `raw_<source>_<connection>`. The rest stands.
[0081](0081-give-each-google-sheets-tab-its-own-job.md) loads each table of a
Google Sheets connection by its own `<source>_<connection>_<table>_load`.

## Context

BigQuery and Snowflake already list each dataset or schema as a named
connection, `sources.bigquery.<connection>`, with its own settings file,
raw dataset, job and schedule. Every other source read one settings file
and loaded one raw dataset, so a client with two accounts in the same tool,
such as several VeraCore systems or several Google service accounts, could
load only one of them.

## Decision

- **A source opts in.** `CONNECTION_SOURCES` in `analytics_client_config`
  lists the sources whose every entry is a named connection: BigQuery,
  Snowflake, VeraCore and Google Sheets. A source in it is always named;
  there is no single-block form, and a block that sets the source's own
  settings directly is refused with a message that says to name it.
- **One naming rule.** A connection is listed as `<source>.<connection>`,
  reads `<source>_<connection>.json`, loads `raw_<connection>` with state in
  the folder `<connection>`, and is loaded by `<source>_<connection>_load`
  with the exclusive-resource tag `<source>-<connection>`. Its assets are
  `raw/<source>/<connection>/<table>`.
- **Names are unique across the client.** A connection name may not be a
  source name, `shopify`, or the name of any other connection under any
  connection source, since two would load the same `raw_<connection>`. The
  dataset name therefore says the connection, not the source, as BigQuery's
  always has.
- **Staging takes one of three forms.**
  - *Per source*: one set of `stg_<source>__*` views unions every enabled
    connection, by the columns the dbt source declares, with a leading
    `connection` column, and keys and joins include it. Its dbt source sets
    `meta.connections: true`. A connection without a table yet is left out of
    that table's union. VeraCore is staged this way.
  - *Per connection*: views read one named connection, as `stg_goodday__*`
    reads `bigquery.goodday`.
  - *None*: Google Sheets and other SQL connections have no toolkit staging.
- **Dropping a connection keeps shared views.** Dropping a connection of a
  per-source-staged source deletes its raw dataset, state and coverage rows,
  and keeps the source's views while client.yaml lists another of its
  connections. Dropping the last one drops the views too.

## Consequences

- A source converts by joining `CONNECTION_SOURCES`, publishing its block as
  `sources.<source>.<connection>`, its job as `<source>_<connection>_load` and
  its settings file as `<source>_<connection>.json` in `contract.json`. A
  consumer reads the `<connection>` template as it already does for BigQuery.
- Converting a source breaks existing client.yaml files that list it as one
  block; the CHANGELOG says how to rename its settings file and reload.
- A client model that reads per-source staging views adds `connection` to its
  joins and keys, since the same ID can appear in two connections.
