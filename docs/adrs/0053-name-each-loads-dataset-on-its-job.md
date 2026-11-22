# 0053: Name each load's dataset on its job

Date: 2026-11-22

## Status

Accepted by the owner on 2026-11-22.

## Context

Dipper lists and starts loads through Dagster's API
([0042](0042-ship-a-contract-with-each-release.md)). Asked where a source's
data lands, it could not say: the dataset each load writes is a constant in
the source's code, or an environment value for Shopify and Loop Returns, and
neither reaches Dagster's API. The owner wants Dipper to know the warehouse
and each load's destination by name, and never anything that signs in.

Copying the dataset names into Dipper would tie it to the toolkit's sources
and go stale when one changes or a client sets a dataset variable.

## Decision

Every job a person may start by hand that loads a source carries one job tag:

| Tag | Value |
| --- | --- |
| `analytics/dataset` | The dataset the load's rows land in, such as `raw_klaviyo`, `raw_<connection>` for a BigQuery connection, `raw_<pipe>` for a client's pipe, or `SHOPIFY_ORDERS_RAW` |

- The value is the name the load gives its destination. A warehouse may store
  it in another letter case, as Snowflake stores an unquoted name in capitals.
- For Shopify and Loop Returns the tag follows the dataset variable when the
  environment sets one, read when the definitions load.
- The tag holds a name only: no database, account, address, user or key.
- `source_check` writes a scratch dataset per draft and carries no tag; its
  run metadata names the dataset.
- The tag's name is in `contract.json` under `startable_jobs.dataset_tag`.

## Consequences

- A tool can say where each load's data goes from Dagster's API alone, and a
  new source reaches it with no change to the tool.
- Dagster copies job tags to each run, so every run also names its dataset.
- The database is not named. A reader takes it from its own warehouse
  settings, and the two can differ when a client loads and reads different
  databases.
- A dataset variable changed without reloading the code location leaves the
  tag stale until the next reload.
