# 0069: Give named connections to connectors

Date: 2026-12-01

## Status

Accepted by the owner on 2026-12-01, after a review of named connections
found a connector with several sources could not take a second account.
Replaces the naming and uniqueness rules of
[0067](0067-let-any-source-have-named-connections.md); the rest of 0067
stands. Amended by [0081](0081-give-each-google-sheets-tab-its-own-job.md),
which gives each Google Sheets table its own job.

## Context

A connector is the outside tool a source loads from, with one set of
credentials. Most connectors have one source, so the two words name the same
thing: VeraCore, Klaviyo. Shopify has thirteen sources that read one store
with one settings file, and more connectors are expected to offer several
sources that a client turns on separately and on different cadences, such as
base and detailed ad performance.

[0067](0067-let-any-source-have-named-connections.md) attaches a named
connection to a source. A connection reads `<source>_<connection>.json` and
loads `raw_<connection>`, so its name must be unique across the client. That
fits a connector with one source. For a connector with several, a second
account would have a settings file per source for the same credentials, and
the second source to list the account's name would be refused, because both
would load `raw_<connection>`.

The rest of 0067's machinery is keyed on `<source>.<connection>` and names no
source: the job and asset names, the exclusive-resource tag, the settings file
lookup, drops, `union_connections()` and the `<connection>` templates in
`contract.json`.

## Decision

- **A connection is an account of a connector.** It is named
  `<connector>.<connection>` and reads one settings file,
  `<connector>_<connection>.json`, whichever of the connector's sources load
  from it.
- **Each source lists the connections it loads.** client.yaml keeps
  `sources.<source>.<connection>`, with that source's own settings beneath
  it. The same connection name under two sources of one connector means the
  same account. A source's cadence and history stay its own.
- **A raw dataset is named for the source and the connection.** A connection
  of a source loads `raw_<source>_<connection>`, with state in a folder of the
  same name. No two listings can load the same dataset, so a connection name
  need only be unique within its source. The rules that a name be unique
  across the client and differ from every source name are withdrawn.
- **Everything keyed on `<source>.<connection>` is unchanged.** The enabled
  name, `<source>_<connection>_load`, the tag `<source>-<connection>`, the
  assets `raw/<source>/<connection>/<table>` and the three staging forms stay
  as 0067 defines them.
- **A connector opts in, with all its sources.** The list of what takes named
  connections holds connectors. A connector in it is always named, as under
  0067.

## Consequences

- A connector with several sources can take a second account by joining the
  list. This record converts none; Shopify's conversion is its own change.
- BigQuery, Snowflake, VeraCore and Google Sheets connections move from
  `raw_<connection>` to `raw_<source>_<connection>`. Existing clients reload
  or rename those datasets, and client models that read them change the
  schema they name. The CHANGELOG says how.
- Per-connection staging, such as views over one BigQuery connection, reads
  the new dataset name.
- `contract.json` names a connection's settings file by its connector, and
  its dataset template changes. A consumer that builds either name from the
  templates follows them.
- Considered and not chosen: listing connections in a block of their own,
  apart from sources. It would say an account once, but it adds a second
  place to edit for the common connector with one source, and the settings
  file already says the account once.
