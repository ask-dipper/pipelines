# Rivo
`analytics_ingestion.rivo` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
for Rivo, the Shopify loyalty and referrals app. The code location
registers it when `client.yaml` lists `rivo`.

## What it loads

Dataset `raw_rivo`:

| Table | Content | Kind |
| --- | --- | --- |
| `points_events` | The points ledger: every earn, spend, expiry and revocation | Windowed on `applied_at`, merged on `id` |
| `widget_events` | Views, clicks and dismissals of the referral widgets | Windowed on `time_at`, merged on `id` |
| `metrics` | Program analytics per period, such as participation rate and member AOV | Windowed on `started_at`, merged on `id` |
| `customers` | Every customer, members and guests, with points balance, store credit and VIP tier | Snapshot: read in full and replaced |
| `points_redemptions` | Rewards redeemed with points, with their codes and whether used, refunded or revoked | Snapshot |
| `referrals` | Referrals with their status, codes and orders | Snapshot |
| `vip_tier_memberships` | Each customer's VIP tier memberships, current and ended | Snapshot |
| `rewards`, `vip_tiers`, `earning_rules`, `referral_campaigns` | The program's settings | Snapshot |

Each table keeps only the columns declared in `rivo.tables`, with their
declared types. Rivo answers `{type, id, attributes}` records; a row is
the attributes with the record's id, and a record without attributes
fails the read. Objects are flattened into columns
(`terms_of_service__show_tos`); lists, and objects keyed by tier names,
stay JSON. Points events and redemptions embed their whole customer; only
`customer__id`, the Shopify customer ID, is kept. A field Rivo adds is
dropped until it is declared. Times are UTC.

Bonus campaigns, earning drops and cashback offers were empty for one client
in November 2026 and are not loaded. Rivo's API has no gift cards or reviews.

## How it reads

Coverage ends at the earlier of the UTC end sent to Rivo (whole seconds)
and the start of the read. Requesting tomorrow cannot confirm future events.

`source.RIVO` is the source: the manifest above and one dlt `rest_api`
config for `https://developer-api.rivo.io/merchant_api/v1/`, sending the
shop's API key as the `Authorization` header itself (`Bearer` is refused).
Every list pages by id, ascending: `pagination[since_id]` is the last id
read, 250 records a request, and a short page is the last. Rivo's
`links.next` is not followed: it switches to page numbers, 25 a page,
which repeat rows under a date filter and loop on the metrics. The windowed
lists ask for `filters[<field>][gte]` and `[lt]`. The lists are read side
by side (dlt's `parallelized`). Rivo states no rate limit; dlt retries
429s and server errors with backoff. Any caller loads it with
`kit.windowed.load(RIVO, env, (start, end), tables)`; it imports no
orchestrator and keeps no cursor.

Rivo writes a customer's `points_expire_at` as a day in words
(`October 06, 2027`); it loads as a date.

## Late changes and deletes

- **Revocations.** Rivo records a revocation as an event of its own
  (`source` `revoked`, with its own `points_diff`) and sets `revoked_at` on
  the event it revokes. A ledger read before the revocation merges the
  new `revoked_at` when that day is read again; the reference consumer
  rereads the last 35 days weekly. Staging marks `is_revoked`.
- **Redemptions** change long after they are made (a code is used,
  expires or is refunded), so they are a snapshot, not a window.
- **Deletes.** Every snapshot is replaced by each load, so a customer,
  redemption, referral, membership or setting Rivo removed is gone from
  raw. Rivo has no feed of deleted ledger events; staging leaves out the
  events of customers Rivo no longer lists. Raw keeps them.
- **Metrics** are recomputed for a couple of days; each refresh rereads
  the last three days.

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/rivo/points_events`, `raw/rivo/widget_events` and
  `raw/rivo/metrics` are daily-partitioned in the client's reporting time
  zone, from `history_start` through today. Today's partition reads up to
  the moment its run starts.
- The snapshot tables are unpartitioned; every run that includes them reads
  them in full.
- `rivo_load` is startable by hand for any tables and days, and is
  serialized on the `rivo` exclusive-resource tag, with a two-hour max
  runtime. A failed window is retried twice.
- A `schedule` block adds `rivo_refresh_schedule`, stopped at first. Each
  tick reads the three days before today and today, and every snapshot.
  It also adds `rivo_weekly_audit_schedule`, which rereads the last 35 days of
  points events early on Sunday.
- A first load is a Dagster backfill of the days you want.

Another orchestrator can call the same `load` with its own windows.

## Settings

In `client.yaml`, under `sources.rivo`:

- `history_start`: the first day of points events, widget events and
  metrics, `YYYY-MM-DD`, in the reporting time zone. Metrics reach back to
  the shop's first orders; the ledger starts when the shop joined Rivo.
- `schedule.refresh`: optional; `daily` or `weekly`.
- `schedule.audits.weekly.at`: optional quoted `"HH:MM"` time of day for
  `rivo_weekly_audit_schedule` on Sunday.

`rivo.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds `api_key`
([credentials](../credentials/rivo.md)). Local runs load
`<state root>/rivo/local/rivo.duckdb`.

## Known limits

- `customers` is about 6,000 requests on a shop of 1.5 million customers,
  about 40 minutes, every refresh: Rivo has no time to filter customers by.
- The customer list always answers `lifetime_earnings_tally` and
  `next_vip_tier` empty, whatever is asked (live, 2026-11-27); only a
  request per customer fills them, so they are not loaded. Lifetime points
  are the sum of a customer's positive `points_diff` in the ledger.

## Checked live

On 2026-11-27, read-only requests against one client's store: the ledger
starts 2026-10-06 (about 2.5 million events, about 13,600 on 18 November and
more than 7,500 on Thanksgiving), 1.5 million customers, 80,000 redemptions,
5,000 referrals, 324,000 VIP tier memberships, 670,000 widget events from
2026-06-25, and about 24 day metrics a day from 2021. Pages took 0.4 to 2
seconds, referrals 6; 40 requests in a row answered in 9 seconds with no
rate-limit headers. Every row a date filter returned fell inside it.

Loaded the same day into DuckLake: 20 to 26 November in one run of 9
minutes (103,554 points events, 151,979 widget events, 147 metrics);
Thanksgiving's 41,484 events matched Rivo's own count within 8 of 41,591.
The snapshots read 1.9 million rows in 55 minutes. Every customer id in
the ledger, redemptions, memberships, widget events and referrals is a
Shopify customer ID found in `customers`; 5 ledger events have none.
