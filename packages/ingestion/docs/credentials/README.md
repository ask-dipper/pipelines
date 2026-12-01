# Getting source credentials

Each source reads one JSON settings file. This page says where those files
go; the page for each system says how to get what goes in it. The exact
fields of each file are in `contract.json` under `secrets_folder.forms`.

| System | Settings file | Guide |
| --- | --- | --- |
| Shopify (every Shopify source) | `shopify.json` | [Shopify](shopify.md) |
| Meta Ads | `meta_ads.json` | [Meta Ads](meta-ads.md) |
| TikTok Ads | `tiktok_ads.json` | [TikTok Ads](tiktok-ads.md) |
| Klaviyo | `klaviyo.json` | [Klaviyo](klaviyo.md) |
| Loop Returns | `loop_returns.json` | [Loop Returns](loop-returns.md) |
| GA4 | `ga4.json` | [GA4](ga4.md) |
| Google Ads | `google_ads.json` | [Google Ads](google-ads.md) |
| Google Search Console | `google_search_console.json` | [Google Search Console](google-search-console.md) |
| Google Sheets, one file per connection | `google_sheets_<connection>.json` | [Google Sheets](google-sheets.md) |
| Gorgias | `gorgias.json` | [Gorgias](gorgias.md) |
| BigQuery, one file per connection | `bigquery_<connection>.json` | [BigQuery](bigquery.md) |
| Snowflake tables and shares, one file per connection | `snowflake_<connection>.json` | [Snowflake](snowflake.md) |
| Impact | `impact_radius.json` | [Impact](impact.md) |
| Roster | `roster.json` | [Roster](roster.md) |
| Fairing | `fairing.json` | [Fairing](fairing.md) |
| Northbeam | `northbeam.json` | [Northbeam](northbeam.md) |
| Okendo | `okendo.json` | [Okendo](okendo.md) |
| Postscript | `postscript.json` | [Postscript](postscript.md) |
| Rivo | `rivo.json` | [Rivo](rivo.md) |
| VeraCore, one file per connection | `veracore_<connection>.json` | [VeraCore](veracore.md) |

The five Google systems share one way of making a credential:
[Google service accounts](google-service-account.md).

## Where the files go

Keep the files in one folder outside the checkout, readable only by you:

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
