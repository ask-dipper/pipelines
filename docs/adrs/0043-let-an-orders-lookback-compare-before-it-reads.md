# 0043: Let an orders lookback compare before it reads

Date: 2026-11-17

## Status

Superseded by [0058](0058-sources-are-orchestrator-agnostic.md): orders
are read by update window, with no cursor, lookback or reconciliation.
Accepted by the owner on 2026-11-17.

## Context

A refresh reads Shopify orders from a cursor on `updated_at`, with a
two-minute lag, because Shopify's search can show a change late. A lookback
rereads a window of change times for anything that appeared later still. The
nightly one covers the last 26 hours and reads every order changed in them in
full ([0024](0024-load-shopify-orders-with-dlt-incremental-merge.md)).

Almost every order in that window is already in raw at the version Shopify
lists. Reading it again costs a full page read and changes nothing. Another
pipeline of the same shop measured the difference on 2026-11-07: listing the
ID and change time of 250 orders cost 13 query points in 0.2 seconds, about a
hundredth of full pages of those orders. After a large sale it listed 63,000
orders in 11 seconds where a full reread took about 10 minutes. This toolkit
has not measured it on a live shop.

0024 rules this out as written. It says "the latest observation always wins;
there is no destination read before the merge", and that version guards need
their own accepted decision.

## Decision

A client may set `sources.shopify_orders.lookback: compare`. The default,
`reread`, is the behavior 0024 describes.

With `compare`, a lookback over a window:

1. Lists the ID and `updatedAt` of every order Shopify shows with a change
   time in the window.
2. Reads from raw the change time of every order changed at or after the
   window's start.
3. Reads in full, by ID, only the orders raw lacks or holds at an older
   change time. An order raw holds at the same or a newer time is not read.

The setting applies to every lookback, scheduled or started by hand. Nothing
else about a lookback changes: it leaves the refresh cursor alone, rereads no
open rejects, publishes no coverage, and records its window in
`ingestion_batches` after its load. The refresh, the history job and count
reconciliation are untouched, so 0024 holds for them as written.

This amends 0024 for the lookback only: with the setting on, a lookback reads
raw before it reads Shopify in full.

## Consequences

- A nightly lookback costs a few listing requests on a quiet day, and reads
  in full only what the refresh missed.
- It trusts that Shopify moves `updatedAt` when an order changes. Every
  refresh already trusts this: the cursor would miss such a change too.
- It gives up one thing a full reread does. An order whose content changed
  at an unchanged `updatedAt` is refreshed by a full reread of its window and
  not by a comparing one. The history job still rewrites a week in full.
- It does nothing about an order raw holds that Shopify no longer lists.
  Count reconciliation finds those, as before.
- Orders are read in full by ID through Shopify's search, 50 per request,
  with one reader. A window in which most orders are missing, such as after a
  long outage, reads no more orders than a full reread would, but more slowly
  per order.
- The run's metadata gains the number of orders listed. No raw table changes
  shape.
