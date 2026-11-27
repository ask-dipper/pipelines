# Okendo reviews
`analytics_ingestion.okendo` is a snapshot source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md)).
The code location registers it when `client.yaml` lists `okendo`. Its dbt
staging model is `stg_okendo__reviews`.

## What it loads

One table, `reviews`, in the dataset `raw_okendo`: every review in the
store's Okendo account, approved, pending and rejected, from the Merchant
REST API. Objects are flattened into columns (`reviewer__email`,
`order__order_id`, `reply__body`); lists (`tags`, `media`,
`attributes_with_rating`, `product_attributes`, `reviewer__attributes`) stay
JSON. Only the columns in `okendo.source.FIELDS` load, with their declared
types; a field Okendo adds is dropped until it is declared.

## How it reads

`source.OKENDO` is the source: a manifest with one snapshot table,
`reviews`, keyed on `review_id`, and a dlt `rest_api` config for
`GET /enterprise/reviews`, once per status (the list answers one status at a
time), 100 reviews a page, oldest first, following each page's `nextUrl`.
Any caller loads it with `kit.windowed.load`; it imports no orchestrator.

Okendo's reviews carry no update time and the list filters on none, yet a
review changes after it is written: moderation, a reply, votes. So every
read takes every review and replaces the table, and the window is ignored. A
review deleted in Okendo leaves `reviews` with the next load; nothing else
records it.

Okendo allows two requests a second. dlt retries rate limits and server
errors with a timeout on each request, and the table is replaced only once
every page has been read, so a failed run leaves the last load in place.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/okendo/reviews` is an unpartitioned asset; every run reads every
  review.
- `okendo_load` is startable by hand, and is serialized on the `okendo`
  exclusive-resource tag. A failed run is retried twice.
- A `schedule` block adds `okendo_refresh_schedule`, stopped at first, at
  `daily` or slower. It skips while a run of the job is active.
- Coverage (`okendo` in `pipelines.coverage`) moves to the start of the last
  complete read.

Another orchestrator can call the same `load`.

## Staging

`stg_okendo__reviews` is one row per review, every status, with Shopify's
product, variant and order IDs as numbers (`shopify_product_id` is null for
a product outside Shopify), UTC times and the JSON lists as they are.
Filter on `status = 'approved'` for the reviews the store shows. Review
text, titles, reviewer names and emails, media and replies are restricted
PII.

## Settings

In `client.yaml`, under `sources.okendo`:

- `schedule.refresh`: optional; `daily` or slower.

`okendo.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `user_id` and
`api_key` (see [Okendo credentials](../credentials/okendo.md)).
`ANALYTICS_ENVIRONMENT` selects the target: local runs load
`<state root>/okendo/local/okendo.duckdb`, and development and production
load the warehouse `client.yaml` names.
