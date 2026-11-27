# Postscript
`analytics_ingestion.postscript` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for Postscript, the SMS marketing platform. The code location registers it
when `client.yaml` lists `postscript`.

## What it loads

Dataset `raw_postscript`:

| Table | Content | Kind |
| --- | --- | --- |
| `subscribers` | SMS subscribers, promotional and transactional, with their opt-in state | Windowed on `updated_at`, merged on `id` |
| `subscriber_ids` | The id of every subscriber Postscript has now | Snapshot: read in full and replaced; prunes `subscribers` |
| `keywords` | The shop's keywords and how often each was texted | Snapshot: read in full and replaced |

Each table keeps only the columns declared in `postscript.source`, with
their declared types. Objects are flattened into columns
(`subscriptions__promotional__can_send`); `properties`, `data` and `tags`
stay JSON. A field Postscript adds is dropped until it is declared.

Postscript's v2 API lists nothing else. Campaigns, flows, messages and
their sends, clicks and revenue have no list endpoint, so this source
cannot load them.

## How it reads

`source.POSTSCRIPT` is the source: the manifest above and one dlt
`rest_api` config for `https://api.postscript.io/api/v2/`, signed with the
shop's private key as a bearer token. `subscribers` asks `/subscribers`
for `updated_at__gte` and `updated_at__lt` set to the window, oldest update
first, with `subscription_type=all` (the list answers only promotional
subscribers otherwise). `subscriber_ids` asks the same list with no filter,
oldest first by `created_at`. Both page by `page` until `page_info.total_pages`.
`keywords` reads `/keywords`, which Postscript does not page. dlt retries
Postscript's 429s with backoff. Any caller loads it with
`kit.windowed.load(POSTSCRIPT, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor.

A subscriber who opts out, opts back in or is edited moves their
`updated_at`, so the window that holds the change reads them again at the
latest state. Opted out subscribers stay listed, with
`subscriptions__promotional__can_send` false.

## Deletes

Postscript has no feed of removed subscribers. Each load of
`subscriber_ids` lists every subscriber Postscript has, and deletes from
`subscribers` each row it no longer lists (`kit.prune`). A row updated
after that load began is kept, since the listing may have read past it. A
deleted keyword leaves `keywords` with the next load.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/postscript/subscribers` is daily-partitioned in the client's
  reporting time zone, from `history_start` through today. Today's partition
  reads up to the moment its run starts.
- `raw/postscript/subscriber_ids` and `raw/postscript/keywords` are
  unpartitioned; every run that includes them reads them in full.
- `postscript_load` is startable by hand for any tables and days, and is
  serialized on the `postscript` exclusive-resource tag. A failed window is
  retried twice.
- A `schedule` block adds `postscript_refresh_schedule`, stopped at first.
  Each tick reads yesterday and today, every subscriber id and every keyword.
- A first load is a Dagster backfill of the days you want.

Another orchestrator can call the same `load` with its own windows.

## Settings

In `client.yaml`, under `sources.postscript`:

- `history_start`: the first day of subscriber changes, `YYYY-MM-DD`, in
  the reporting time zone. Every subscriber's latest change falls on or
  after the day they joined, so the shop's first day reads everyone.
- `schedule.refresh`: optional; `daily` or `weekly`.

`postscript.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key`
([credentials](../credentials/postscript.md)). Local runs load
`<state root>/postscript/local/postscript.duckdb`.

## Known limits

- Pages are numbered, not keyset cursors, and Postscript documents no page
  size parameter. A subscriber updated while a window is read leaves that
  window and can shift a later row onto a page already read; the next
  refresh of that day reads it.
- Listing every subscriber id reads the whole subscriber list each time.
