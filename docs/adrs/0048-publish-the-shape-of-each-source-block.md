# 0048: Publish the shape of each source's block in client.yaml

Date: 2026-11-21

## Status

Accepted on 2026-11-21, when the owner approved adding Loop Returns, BigQuery
and Google Sheets to the sources a person can add from Dipper. Amends
[0047](0047-describe-each-settings-file-a-person-fills-in.md). Extended by
[0067](0067-let-any-source-have-named-connections.md), which lets any source
list named connections.

## Context

Dipper turns a source on by adding its block to `client.yaml`. For most
sources the block holds only a schedule and a history start, which Dipper
builds itself. Three sources need settings only the person knows: Loop
Returns' `shop_id`, a BigQuery connection's project, dataset and tables, and
the Google Sheets tabs to capture. A wrong value there does more than fail one
load: `client.yaml` stops parsing and every load stops at the next start.
`contract.json` listed which settings each block takes, but not what they must
hold.

Google Sheets kept its tabs in `google_sheets.json`, beside the key, and a
BigQuery connection's file was the bare service account key. Neither file fit
a form of fields, so ADR 0047 left both written by hand.

## Decision

- `analytics_client_config.blocks` describes each source's block as JSON
  Schema: its settings, which are required, and what each must hold.
  `contract.json` publishes them under `client_yaml.blocks`, by the block's
  path, such as `sources.loop_returns` or `sources.bigquery.<connection>`.
- The schemas describe a subset of what the parser accepts. A test keeps each
  schema's settings equal to the parser's and runs both over the same good and
  bad blocks. The parser stays the final word, such as on whether a day
  exists, so a tool still has Dagster load the file after it writes it.
- The Google Sheets tabs move to `sources.google_sheets.sheets` in
  `client.yaml`, as BigQuery's tables already are. `google_sheets.json` holds
  only `service_account`.
- A BigQuery connection's file holds its key under `service_account`, like
  every other Google source's file.
- Both files get a form, so a person can enter either key in Dipper.

## Consequences

- A tool can check a block before it commits it and name the setting that is
  wrong, and a source whose block changes reaches the tool through the
  contract.
- Upgrading a client moves its tabs from `google_sheets.json` into
  `client.yaml` and wraps each `bigquery_<connection>.json` key in
  `{"service_account": ...}`.
- Removing a setting or tightening a schema changes the contract and breaks
  its users.
