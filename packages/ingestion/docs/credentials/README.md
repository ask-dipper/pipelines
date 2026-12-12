# Getting source credentials

Each source reads one JSON settings file. This page says where those files
go; the page for each system says how to get what goes in it. The exact
fields of each file are in `contract.json` under `secrets_folder.forms`.

Each system has a guide in this folder, named for the system, such as
[Klaviyo](klaviyo.md). A guide starts with the name of its settings file:

- A source reads `<connector>.json`, such as `klaviyo.json`. Sources of one
  system share its file: every Shopify source reads `shopify.json`.
- A connector with named connections reads one file per connection,
  `<connector>_<connection>.json`, such as `veracore_<connection>.json`.

`contract.json` lists every source's file under `secrets_folder.files`.

The five Google systems share one way of making a credential:
[Google service accounts](google-service-account.md).

## Where the files go

If a form writes your keys, [prepare an encrypted settings
folder](../../../../docs/encrypted-source-settings.md) first. The JSON in
each guide describes the fields inside the encrypted file. Never paste plain
JSON into a prepared directory.

When you supply JSON directly, keep the files outside the checkout in a
private directory:

```sh
mkdir -p ~/.config/analytics-platform/local/sources
chmod 700 ~/.config/analytics-platform/local/sources
(umask 077; ${EDITOR:-vi} ~/.config/analytics-platform/local/sources/klaviyo.json)
```

Point the local stack at the folder in the ignored `deploy/compose/.env.local`
(copy `.env.local.example` first), using the full path, not `~`:

```sh
SOURCE_SETTINGS_HOST_DIR=/Users/<you>/.config/analytics-platform/local/sources
```

Then list the source in `client.yaml` and run `./scripts/platform local up`.
A listed source without its file stops the ingestion code location from
loading, so add a source to `client.yaml` only once its file exists. The
[live local loads](../../../../deploy/compose/README.md#live-local-loads-adr-0029)
section has the details, including file permissions for Docker.

## Rules for every credential

- Ask for read-only access. No source writes back to any system.
- Prefer a credential that belongs to the company, such as a system user or
  service account, over one tied to a person who may leave.
- Never commit a settings file or paste one into an issue or chat.
