# Postscript
`analytics_ingestion.postscript` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for Postscript, the SMS marketing platform. The code location registers it
when `client.yaml` lists `postscript`.

## What it loads

Dataset `raw_postscript`:

| Table | Content | Kind |
| --- | --- | --- |
| `subscribers` | SMS subscribers with their opt-in state, opted out ones included | Windowed on `updated_at`, merged on `id` |
| `subscriber_ids` | The id of every subscriber Postscript has now | Snapshot, weekly: read in full and replaced; prunes `subscribers` |
| `keywords` | The shop's keywords and how often each was texted | Snapshot: read in full and replaced |

Each table keeps only the columns declared in `postscript.source`, with
their declared types. Objects are flattened into columns
(`subscriptions__promotional__can_send`); `properties`, `data` and `tags`
stay JSON. A field Postscript adds is dropped until it is declared.
Postscript writes times without an offset; they load as UTC.

Postscript's v2 API lists nothing else. Campaigns, flows, messages and
their sends, clicks and revenue have no list endpoint, so this source
cannot load them.

## How it reads

If a key listing would delete every eligible subscriber row, the load fails
before pruning. Check the account and the complete key listing before retrying.

`source.POSTSCRIPT` is the source: the manifest above and one dlt
`rest_api` config for `https://api.postscript.io/api/v2/`, signed with the
shop's private key as a bearer token. Postscript answers `/subscribers` 25
at a time, with no page size to ask for, in ascending `ps_id` order whatever
`sort` says. It ignores `page` once a filter is set and refuses it past
page 1,000, so every list is read by keyset (`source.PsIdPages`): each
request asks for `ps_id__gt` the previous page's largest `ps_id`, until a
page reports `page_info.total_pages` 1 or comes back empty. A filtered list
also slows with the rows it matches. So `subscribers`
reads the window five minutes at a time, asking for `updated_at__gte` and
`updated_at__lt`, several slices at once (dlt's `parallelized`, five
requests in flight), and `subscriber_ids` reads joins a day at a time
(`created_at__gte`, `created_at__lt`) from 2018 through tomorrow the same
way. `keywords` reads `/keywords`, which Postscript does not page. dlt
retries 429s and server errors with backoff. Any caller loads it with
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
  serialized on the `postscript` exclusive-resource tag, with a four-hour
  max runtime. A run of `subscriber_ids` by hand needs the weekly run's
  `dagster/max_runtime=86400` tag. A failed window is retried twice.
- A `schedule` block adds `postscript_refresh_schedule`, stopped at first.
  Each tick reads yesterday and today and every keyword, about 1,600
  requests on a large shop. It also adds
  `postscript_weekly_audit_schedule`, which reads `subscriber_ids` alone early
  on Sunday, with up to a day to run.
- A first load is a Dagster backfill of the days you want.

Another orchestrator can call the same `load` with its own windows.

## Settings

In `client.yaml`, under `sources.postscript`:

- `history_start`: the first day of subscriber changes, `YYYY-MM-DD`, in
  the reporting time zone. Every subscriber's latest change falls on or
  after the day they joined, so the shop's first day reads everyone.
- `schedule.refresh`: optional; `daily` or `weekly`.
- `schedule.audits.weekly.at`: optional quoted `"HH:MM"` time of day for
  `postscript_weekly_audit_schedule` on Sunday.

`postscript.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key`
([credentials](../credentials/postscript.md)). Local runs load
`<state root>/postscript/local/postscript.duckdb`.

## Known limits

- A subscriber updated while their slice is read moves out of it; the slice
  that holds the new update time reads them, in this load or the next.
- The list answers only the default subscription type: on 2026-11-27
  `subscription_type=all` and `transactional`, `sort=created_at__asc` and
  any page size parameter answered HTTP 500. Subscribers known only for
  transactional messages may be missing.

## Checked live

On 2026-11-27, read-only requests against one client's store: about 76,750
pages of 25 subscribers (1.9 million), 1 to 3 seconds a request, no rate-limit
headers; 25 November alone was about 1,000 pages, one hour about 21. A page
past the last answers HTTP 400. 32 keywords, unpaged. No other list
endpoint exists (`/campaigns`, `/automations`, `/segments`, `/messages` are
404).

The first DuckLake load, of 25 to 27 November, found the limits of hourly
slices: on Thanksgiving evening about 20,000 subscribers changed an hour,
the first page of such an hour took 26 seconds, two hours answered HTTP 500
after 30 seconds, and the run made no progress for over 15 minutes. Slices
are five minutes since. It also showed that a filtered list answers page 1
for every `page` (25 November loaded 610 of about 24,000 changed
subscribers), while `ps_id__gt` steps through it: an hour of 484
subscribers read as 20 pages of new rows, none repeated. Lists are read by
`ps_id` since.
