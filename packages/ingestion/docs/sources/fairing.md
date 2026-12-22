# Fairing
`analytics_ingestion.fairing` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for Fairing's post-purchase surveys. The code location registers it when
`client.yaml` lists `fairing`.

## What it loads

Dataset `raw_fairing`:

| Table | Content | Kind |
| --- | --- | --- |
| `responses` | Survey answers with their order, customer and UTM details | Windowed on `updated_at`, merged on `id` |
| `response_ids` | The id of every response Fairing has now | Snapshot: read in full and replaced; prunes `responses` |
| `questions` | The question stream with each question's answer options | Snapshot: read in full and replaced |

Each table keeps only the columns declared in `fairing.source`. Times are
timestamps; every other value stays text in JSON's spelling (`120.00`,
`true`), and a list is JSON text, so nothing is reinterpreted at load;
staging gives each its type. A field Fairing adds is ignored until it is
declared.

## How it reads

If a key listing would delete every eligible response row, the load fails
before pruning. Check the account and the complete key listing before retrying.

`source.FAIRING` is the source: the manifest above and one dlt `rest_api`
config for `https://app.fairing.co/api/`. `responses` asks `/responses` for
`updated_at_min` and `updated_at_max` set to the window, oldest update
first, a thousand a page (Fairing's largest). `response_ids` asks the same
list with no filter. `questions` reads `/questions`, which Fairing does not
page. dlt follows each page's `next` link, retries Fairing's 429s after
their `Retry-After`, and merges. Any caller loads it with
`kit.windowed.load(FAIRING, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor.

A response Fairing recategorizes or a customer edits moves its `updated_at`,
so the window that holds the change reads it again at its latest state, and
`original_response` keeps the answer before.

## Deletes

Fairing has no feed of deleted responses. Each load of `response_ids`
lists every response Fairing has, and deletes from `responses` each row it
no longer lists (`kit.prune`). A row updated after that load began is kept,
since the listing may have read past it. A deleted question leaves
`questions` with the next load.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/fairing/responses` is daily-partitioned in the client's reporting
  time zone, from `history_start` through today. Today's partition reads up
  to the moment its run starts.
- `raw/fairing/response_ids` and `raw/fairing/questions` are unpartitioned;
  every run that includes them reads them in full.
- `fairing_load` is startable by hand for any tables and days, and is
  serialized on the `fairing` exclusive-resource tag. A failed window is
  retried twice.
- A `schedule` block adds `fairing_refresh_schedule`, stopped at first. Each
  tick reads yesterday and today, every response id and every question.
- A first load is a Dagster backfill of the days you want.

Another orchestrator can call the same `load` with its own windows.

## Settings

In `client.yaml`, under `sources.fairing`:

- `history_start`: the first day of responses, `YYYY-MM-DD`, in the
  reporting time zone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`fairing.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key`
([credentials](../credentials/fairing.md)). Local runs load
`<state root>/fairing/local/fairing.duckdb`.

## Known limits

- Listing every response id reads the whole response list, a thousand a
  request, at Fairing's 100 requests a minute. On 2026-11-26 one client's
  641,000 responses took about seven minutes of a nine-minute run, and the
  list grows. It shares that limit with the window's reads.
- Fairing fills `order_total_usd` only for some stores; one client's is empty.

## Checked live

On 2026-11-26 a load of 2026-11-01 to 2026-11-08 against one client's store
read 84,995 responses, 640,980 response ids and 6 questions with no 429s. Both
lists hold their rows under `data`; `/responses` answers one empty page with
`next: null` after the last full or partial page, and its `next` link keeps
the filters. Response ids are 21-character opaque strings; order and
customer ids are Shopify's numeric ids. Every numeric and boolean text value
cast cleanly in staging. Fairing's Cloudflare refuses Python's default
`urllib` user agent (error 1010); dlt's requests session is accepted.
