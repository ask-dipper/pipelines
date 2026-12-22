# Shopify customers
`analytics_ingestion.shopify.customer_source` is a windowed source
([ADR 0058](../../../../docs/adrs/0058-sources-are-orchestrator-agnostic.md))
that loads raw Shopify customer profiles into their own dlt pipeline, dataset
and state. The code location registers it when `client.yaml` lists
`shopify_customers`. The credential needs `read_customers` and, for names,
email, phone, addresses and notes, Shopify's protected customer data approval;
it never needs order scopes. Shopify's own order count, spend and statistics
are not read: order metrics come from orders.

## What it loads

Dataset `raw_shopify_customers`, three tables:

| Table | Nested tables | Kind |
| --- | --- | --- |
| `customers` | `__tax_exemptions`, `__addresses`, `__tags`, `__metafields`, `__company_contacts` | Windowed on `updated_at`, merged on `(shop_id, customer_id)` |
| `customer_ids` | none | Snapshot of every customer ID Shopify has, replaced by each load; prunes `customers` |
| `customer_field_access` | none | Snapshot of each field group's access, replaced by each load |

`customers` holds identity, names, locale, account state, consent for email,
SMS and WhatsApp, tax exemption, note, default address and `tax_id`. Every
child row carries `shop_id` and `customer_id`, so no reader needs dlt's
`_dlt_*` keys. A nested table no row has needed yet is created empty, so a
reader finds it. A merge replaces a customer's children as a whole: a removed
child disappears. `customers__addresses.is_default_address` compares with
`defaultAddress.id`; `customers__company_contacts` has one row per
`(company_contact_id, company_location_id)`, with `company_location_id` `''`
when the contact has no role assignment. `tests/fixtures/raw_schema/shopify_customers.json`
lists every column with its type.

`customer_ids` lists every customer Shopify has, which is how deletions are
found: Shopify has no deletion feed for customers. When a load replaces
`customer_ids`, it deletes from `customers` and its nested tables every
customer the list no longer names (`kit.prune`). A customer whose `updated_at`
is at or after the moment the load started is kept, since it may have been
created after the listing passed it. Deleting a customer purges its profile
and child personal data from raw; it does not redact the contact values on
historical orders, which need their own retention rules.

Restricted personal data: names, `customer_note`, email, phone, address
columns, coordinates, tags, metafield values and `tax_id`. Tags, notes and
metafield values start restricted because they can hold unexpected personal
data. Shopify's `state` is meaningful for Classic Customer Accounts, and
`verifiedEmail` can default to true for customers created through the admin or
API. A missing email, phone, SMS or WhatsApp object leaves every column of that
channel NULL; it never becomes an unsubscribed state.

## Field groups and access

Every load first checks the shop identity and the `read_customers` scope,
then probes each group with a one-customer query. Only `available` groups are
read, so a denied group never fails the load. Columns of a group not read are
NULL, and `customer_field_access` is the only way to tell that from a source
NULL. Statuses: `available`, `access_denied`, `unsupported` (the field is not
valid for the pinned API version) and `excluded`.

| Group | Fields |
| --- | --- |
| `profile` (required) | IDs, timestamps, locale, state, email verification, subscriber status, data sale opt-out, tax exemption, default address ID |
| `names` | `first_name`, `last_name`, `display_name`, `customer_note` |
| `email` | `defaultEmailAddress` address, format validity, consent, tracking level |
| `phone` | `defaultPhoneNumber.phoneNumber` and SMS consent |
| `whatsapp_consent` | WhatsApp consent |
| `addresses`, `tags`, `metafields` | Complete connections, read to the last page |
| `tax_id` | Conditional: `taxSettings.taxId`, only with `collect_tax_id: true` after a reporting purpose is approved; otherwise `excluded` |
| `company_contacts` | Conditional B2B: contact, company and role-assignment locations |
| `external_identities` | `excluded`: Multipass and identity-provider identifiers have no demonstrated linking need |

Metafield values are excluded by default. List a pair such as
`{namespace: custom, key: loyalty_tier}` under `approved_metafields` only after
approval of each exact namespace/key pair and its reporting purpose.
Namespaces starting with `secret`, `$app:`, `multipass`, `password` or `token`
remain excluded even when listed. Wildcards are rejected. After an approval
change, reload every day from `history_start` to replace existing child rows.

## How it reads

ID searches start without an ID filter. Only a real page boundary adds one.
A search warning stops the read rather than accepting a possibly ignored filter.

If a key listing would delete every eligible customer row for a shop, the load fails
before pruning. Check the account and the complete key listing before retrying.

`windowed(collect_tax_id, approved_metafields)` is the source: the manifest
above and one dlt source with a resource per table. A load of `[start, end)`
searches `customers` for customers whose `updated_at` falls in the window, 50
a request, follows each one's addresses, metafields and role assignments to
their last page, and merges it as Shopify has it now. `customer_ids` lists
every customer's ID, 250 a request, whatever the window. Any caller loads it
with `kit.windowed.load(windowed(...), env, (start, end), tables)`; it imports
no orchestrator and keeps no cursor, version or evidence.

The listing is sorted by ID, which for customers is numeric. A search follows
its own cursor, and after 20,000 nodes, before Shopify's 25,000-node cursor
limit, a new search starts after the last ID read (`id:>N`,
`extract.listing`). A customer out of ID order fails the load. A customer
deleted while its children are read is left out of that load. A customer that
breaks the field contract fails the load, with an error that names the field
and never the value. The source reads GraphQL with the Shopify client every
Shopify source shares (`shopify.client`), which spends Shopify's query cost
and retries throttled and failed requests.

| Module | Responsibility |
| --- | --- |
| `customer_model` | Table and column declarations |
| `customer_queries` | Pinned selections per field group and page sizes |
| `customer_parse` | Source customer to rows; NULLs for groups not read |
| `customer_source` | The manifest, the probes, the reads and the dlt resources |
| `source_declaration`, `defs/sources.py` | The source's declaration, and the reference Dagster consumer built from it |

## How it runs

In this repository, the reference Dagster consumer (`kit.partitioned`) runs it:

- `raw/shopify_customers/customers` is partitioned by day in the reporting
  time zone, from `history_start`. Today is a partition too, read up to the
  moment the run starts. `raw/shopify_customers/customer_ids` and
  `raw/shopify_customers/customer_field_access` are unpartitioned; every run
  that selects them reads them in full.
- `shopify_customers_load` is startable by hand for any table and range of
  days, and is serialized on the `shopify-customers` exclusive-resource tag.
  A failed window is retried twice.
- A `schedule` block adds `shopify_customers_refresh_schedule`, stopped at
  first. At `hourly`, ticks run an incremental refresh of today's updated
  customers (plus any recoverable gap) from five minutes before the end of
  that day's last read, skipping while a run of the job is active, and pair
  with `shopify_customers_daily_audit_schedule`, which queues behind active
  loads once a day to reread yesterday and today and list every accessible
  field. At `daily` or `weekly`, the refresh runs both steps together with no
  daily audit schedule. At every cadence the block also adds
  `shopify_customers_weekly_audit_schedule`, on while the refresh schedule
  is, which alone
  lists every customer ID, early each Sunday (on a 300,000-customer store
  about 1,200 requests), so a deleted customer leaves raw within a week.
- Coverage (`shopify_customers` in `pipelines.coverage`) moves to a window's
  end once `customers` has every day through it.

Backfill every day from `history_start` before turning on the schedule.

## Settings

In `client.yaml`, under `sources.shopify_customers`:

- `history_start`: required; the first day of customer updates, as
  `YYYY-MM-DD` in the reporting time zone.
- `schedule.refresh`: optional; `hourly`, `daily`, or `weekly`
  ([cadences](../client-configuration.md#schedules-and-lanes)).
- `schedule.audits.daily.at`: optional quoted `"HH:MM"` time of day for
  `shopify_customers_daily_audit_schedule` when `schedule.refresh` is
  `hourly`.
- `collect_tax_id`: optional, default `false`; see
  [field groups](#field-groups-and-access).
- `approved_metafields`: optional exact `{namespace, key}` pairs whose values
  are collected; default none.

The code location reads them when it loads, so a change applies once it
reloads. `shopify.json` in `ANALYTICS_SOURCE_SECRETS_ROOT` holds the shop
domain and Admin API token, as for every Shopify source.
The raw schema is `raw_shopify_customers`. Local runs load
`<state root>/shopify_customers/local/shopify_customers.duckdb`; the pipeline
is `shopify_customers_dlt_<environment>_<shop>`.
