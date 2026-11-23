# Shopify customers
`analytics_ingestion.shopify` also loads raw Shopify customer profiles into an
independent dlt pipeline, dataset and state. It never requires order scopes:
the credential needs `read_customers` and, for names, email, phone, addresses
and notes, Shopify's protected customer data approval. The source does not
calculate customer behavior. Shopify-provided summaries are kept as read.
This package reports coverage and access evidence; it sets no freshness
thresholds.

| Module | Responsibility |
| --- | --- |
| `customer_model` | Table and column declarations |
| `customer_queries` | Pinned 2026-10 selections per field group and the query version |
| `customer_parse` | Source customer to root row and child lists; nulls for unselected groups |
| `customer_source` | The customer reader: probes, paged reads, child completion, rejects; evidence rows |
| `customer_reconcile` | Deletion confirmation after a full sweep, personal-data purge |
| `defs/shopify_customers.py` | Asset, reconcile asset, two jobs, three schedules (stopped by default) |

## Customer configuration

| Setting | Meaning |
| --- | --- |
| `sources.shopify_customers` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | First refresh start (instant with offset, whole seconds). No `schedule` block means no schedules |
| `schedule.refresh` | Refresh [cadence](../client-configuration.md#schedules-and-lanes), `every_5_minutes` or slower. Required in a `schedule` block |
| `collect_tax_id` | Collect `taxSettings.taxId` (default `false`); see [field groups](#field-groups-and-access) |
| `approved_metafields` | Exact `{namespace, key}` pairs whose values are collected (default none) |
| `SHOPIFY_CUSTOMERS_DATASET` | Raw schema (default `SHOPIFY_CUSTOMERS_RAW`) |

Runs read `collect_tax_id` and `approved_metafields` from `client.yaml` when
they start, so a change applies to the next run.

Customers are their own kit source, `shopify_customers`. Local runs load
`<state root>/shopify_customers/local/shopify_customers.duckdb`, which local dbt
does not attach yet; development and production use the same warehouse database
as orders. The pipeline is `shopify_customers_dlt_<environment>_<shop>` with its
working state in `<state root>/shopify_customers/<environment>/`. The customer
jobs carry `analytics/exclusive-resource=shopify-customers`.

## Raw tables

All tables are in the customer dataset. Child rows carry `shop_id` and
`customer_id`. `tests/fixtures/raw_schema/shopify_customers.json` lists every
column with its type and nullability, and a test keeps it equal to
`customer_model`.

| Table | Grain and content |
| --- | --- |
| `customers` | `(shop_id, customer_id)`: identity, names, locale, account state, consent for email, SMS and WhatsApp, tax, note, default address ID, Shopify summaries, `tax_id`, `_batch_id`, `_observed_at`, `_extraction_kind`, `_query_version`, `_extraction_revision`, `_api_version` |
| `customers__tax_exemptions` | One row per exemption code, with `position` |
| `customers__addresses` | Every `addressesV2` address; `is_default_address` compares with `defaultAddress.id` |
| `customers__tags` | Original tag values, with `position` |
| `customers__metafields` | Approved metafields with ID, namespace, key, type, value and timestamps |
| `customers__company_contacts` | One row per `(company_contact_id, company_location_id)`; `company_location_id` is `''` when the contact has no role assignment |
| `customer_batch_evidence` | One row per successful run: window, `is_full_sweep`, counts, versions |
| `customer_field_access` | Access status per field group per run |
| `customer_metafield_inventory` | Namespace, key and type counts per run, with `collected`; no values |
| `customer_source_status` | `available`, `unknown` or `confirmed_unavailable` per customer, no personal data |
| `shopify_customer_rejects` | Customers that broke the contract |

Restricted personal data: names, `customer_note`, email, phone, address
columns, coordinates, tags, metafield values and `tax_id`. Tags, notes and
metafield values start restricted because they can hold unexpected personal
data. Shopify's `state` is meaningful for Classic Customer Accounts, and
`verifiedEmail` can default to true for customers created through the admin or
API. A missing email, phone, SMS or WhatsApp object leaves every column of that
channel NULL; it never becomes an unsubscribed state.

Each child table is created empty after the first run, so a store with no
addresses, metafields or company contacts still has every table. Every merge
replaces a customer's children as a whole: a removed child disappears and an
empty collection leaves no rows.

## Field groups and access

Every run first checks the shop identity and the `read_customers` scope, then
probes each group with a one-customer query. Only `available` groups are
selected, so a denied group never fails the run. Columns of an unselected
group are NULL, and `customer_field_access` is the only way to tell that from a
source NULL. Statuses: `available`, `access_denied`, `unsupported` (the field
is not valid for the pinned API version) and `excluded`.

| Group | Fields |
| --- | --- |
| `profile` (required) | IDs, timestamps, locale, state, email verification, subscriber status, data sale opt-out, tax exemption, default address ID |
| `names` | `first_name`, `last_name`, `display_name`, `customer_note` |
| `email` | `defaultEmailAddress` address, format validity, consent, tracking level |
| `phone` | `defaultPhoneNumber.phoneNumber` and SMS consent |
| `whatsapp_consent` | WhatsApp consent |
| `addresses`, `tags`, `metafields` | Complete connections, paginated to the last page |
| `summaries` | `numberOfOrders`, `amountSpent`, `lastOrder.id` |
| `statistics` | `predictedSpendTier`, `rfmGroup`, where available |
| `tax_id` | Conditional: `taxSettings.taxId`, only after a reporting purpose is approved and `collect_tax_id: true`; otherwise `excluded` |
| `company_contacts` | Conditional B2B: contact, company and role-assignment locations |
| `external_identities` | `excluded`: Multipass and identity-provider identifiers have no demonstrated linking need |

Metafield values are excluded by default. List a pair such as
`{namespace: custom, key: loyalty_tier}` under `approved_metafields` only after
approval of each exact namespace/key pair and its reporting purpose. The inventory
records accessible namespace/key/type counts even when values are excluded.
Namespaces starting with `secret`, `$app:`, `multipass`, `password` or `token`
remain excluded even when listed. Wildcards are rejected. After an approval
change, run a complete sweep before dbt builds on the change, to replace existing
child rows.
The `field_group_access` asset check warns while any group is denied or
unsupported. Before enabling the source, run a read-only probe that verifies
`read_customers` and every enabled group, and check that a 50-customer query's
requested cost stays below Shopify's 1,000-point request limit.

## Customer loading

| Kind | Reads | Cursor |
| --- | --- | --- |
| `refresh` | `updated_at` from the dlt cursor, with a two-minute lag; the first run starts at the seed | dlt state |
| `lookback` | An explicit `[start, end)` by `updated_at` (manual repair) | none |
| `reextract` | An explicit `[start, end)` by `updated_at` | none |
| `sweep` | Every customer updated before `end`, from the epoch | none |

A refresh reads 50 customers a page and follows addresses, metafields and role
assignments to their last page before it keeps a customer. Each search stops at
25,000 roots and continues from the last timestamp second. It rereads that
second to avoid truncation or duplicate output. A second with 25,000 customers
cannot be split safely and fails the run. A cursor that does
not advance, a missing `hasNextPage` or a request, byte or time limit fails the
run, and dlt discards the extract, so a failed run loads nothing and keeps the
cursor. The shared [write policy](../adding-a-source.md#write-policy) deletes completed dlt job files
after loading. Failed and pending packages remain recoverable; reconciliation
fails until a load run finishes them.
A package left by a killed run loads first on the next run. These steps are
the `load_cycle` that orders also run. A customer
that breaks the field contract goes to `shopify_customer_rejects` with an error
that names the field and never the value. The next refresh re-reads open rejects
by ID. The `open_rejects` check warns for a day and then fails.

Shopify may not advance `updatedAt` when the order count, spending or
subscription status change. The nightly sweep refreshes those summaries, so a
summary is as fresh as the last complete sweep, not the last refresh. After
each successful load one row in `customer_batch_evidence` records the covered
`[window_start, window_end)`, so an empty window still proves coverage, and
`is_full_sweep` tells a sweep from a window.

Launch a run by hand with the `shopify_customers_dlt_load` job:

```yaml
ops:
  raw__shopify__shopify_customers_raw:
    config:
      kind: sweep            # refresh | lookback | reextract | sweep
      start: "2026-10-01T00:00:00+00:00"
      end: "2026-10-02T00:00:00+00:00"
```

| Schedule | Cadence | Run |
| --- | --- | --- |
| `shopify_customers_dlt_refresh_schedule` | `schedule.refresh` | `refresh`; skips while a customer run is active |
| `shopify_customers_dlt_sweep_schedule` | Daily, in the 01:00 hour | `sweep` |
| `shopify_customers_reconcile_schedule` | Daily, in the 04:00 hour | Deletion confirmation |

The nightly full sweep also covers the former 26-hour lookback population, so
customers have no scheduled lookback. Use manual `reextract` or `lookback` windows
for repair; neither advances the refresh cursor. Order schedules are unchanged.

The load job uses one exclusive slot for sweeps and refreshes. Before enabling
schedules, measure a full-store sweep and refresh, including scheduler wait.
See the [activation procedure](../../../transformations/README.md#customer-activation).
A bounded single-page cost probe does not prove full-sweep throughput. Schedules
remain stopped until the activation checks pass. On an existing deployment,
stop `shopify_customers_dlt_lookback_schedule` and let its queued or active runs
finish before deploying this removal.

## Deletion and unavailability

Shopify has no deletion feed for customers. `shopify_customers_reconcile` uses
the newest complete full traversal. Candidates are raw customers that sweep
did not load, plus unresolved rejects, including customers never loaded.
Destination SQL finds these IDs without loading the customer population into
memory. A profile parse rejection does not imply a traversal gap, so it cannot
block deletion of unrelated customers.
Access denial, a partial traversal, a limit or one missing read never
confirm a deletion:

1. No complete sweep means no marks.
2. More than 500 candidates mark nothing and fail the run by default.
   For a reviewed bulk deletion, set `max_candidates` on the
   `raw__shopify__shopify_customer_source_status` op in
   `shopify_customers_reconcile` run config. The override accepts 1 through 5000.
3. Shop identity and scope are checked again, then each candidate is read by ID
   twice. A candidate a read returns is marked `unknown` and kept.
4. A candidate that is null in both reads is `confirmed_unavailable`: its root
   and child rows are deleted and only its ID and status remain.
5. A confirmed customer that a later sweep reads is marked `available`.

Deleting a customer purges its profile and child personal data from raw.
This operation does not redact the contact values recorded on historical orders.
Those values require separate retention and redaction rules before rollout;
retaining order facts does not authorize indefinite contact-data retention.
A customer-redaction request that removes the source customer follows the same
path: the next sweep and reconcile purge it. With successful daily sweeps and
reconciliation, raw can hold a stale profile for up to a day. A failed sweep or
reconciliation extends that interval.

Coverage evidence counts unresolved rejects even when duplicate reject events
are suppressed. A customer that disappears during child pagination makes the
coverage `partial`.
Tax IDs remain excluded until a reporting purpose is approved and
`collect_tax_id: true` is set explicitly in `client.yaml`.

Confirmed-unavailable purges delete children before the root in one transaction
per batch. An interrupted purge retains the root as a retry candidate, even
when its reject is closed and the latest sweep loaded that root. Reconciliation
reads its persisted unavailable status and repeats the direct absence checks.
Only literal null direct reads count as absence; malformed reads fail the run.
Reconciliation uses complete full-traversal evidence, including traversals with
profile rejects. Each candidate still requires two direct null reads, with shop
and scope revalidation between them. A confirmed-unavailable status closes older
rejects; a later rejection reopens them. The combined loaded, rejected and
interrupted-purge candidate set remains subject to the deletion limit.
