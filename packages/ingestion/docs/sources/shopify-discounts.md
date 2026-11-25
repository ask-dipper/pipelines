# Shopify discounts

Discounts are a fifth Shopify source with their own pipeline, dataset and
state. They let an order's discount code be joined to the deal it stood for.
The source loads two entities with the shared load cycle: code and automatic
discounts with their item lists and metafields, then the redeem codes of code
discounts. The credential needs the `read_discounts` scope.

| Module | Responsibility |
| --- | --- |
| `discount_model` | Table and column declarations |
| `discount_queries` | Pinned 2026-10 selections, page sizes and the query version |
| `discount_parse` | Source discount and redeem code to rows |
| `discount_source` | The discount reader with item completion, and the run |
| `discount_codes` | The redeem code reader, appending codes newer than those stored |
| `defs/shopify_discounts.py` | Asset, one job, one daily refresh schedule (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.shopify_discounts` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.start` | First refresh start (instant with offset, whole seconds). No `schedule` block means no schedule |
| `schedule.refresh` | Refresh [cadence](../client-configuration.md#schedules-and-lanes), `daily` or `weekly`. Required in a `schedule` block |
| `SHOPIFY_DISCOUNTS_DATASET` | Raw schema (default `SHOPIFY_DISCOUNTS_RAW`) |

Local runs load `<state root>/shopify_discounts/local/shopify_discounts.duckdb`.
The job `shopify_discounts_dlt_load` carries
`analytics/exclusive-resource=shopify-discounts`. Launch it by hand with
`ops.raw__shopify__shopify_discounts_raw.config` set to `start`, `end` and
`kind` (`refresh`, `reextract` or `sweep`, default `reextract`). No dbt model
reads the dataset yet.

Discounts keep versions like products: the key is the discount ID and
`updated_at`, and a version loads only when its content hash differs from the
last read. Status and usage counts are not read, so a sale or an expiry adds
no version; `starts_at` and `ends_at` say when a version applies.

Shopify sorts `codeDiscountNodes` by an update time that can disagree with
the `updatedAt` each discount reports, so a read accepts pages out of that
order. A read that reaches the 25,000-node cap must be sorted to be split,
and fails if it is not.

Redeem codes are appended rather than versioned. A bulk discount can hold
hundreds of thousands of codes, so each run adds only codes newer than the
newest code stored for that discount, and a code is never changed or
removed. Shopify does not always advance a discount's `updatedAt` when an app
adds codes, so a refresh also checks every active code discount whose codes
are already stored. The listing carries each discount's newest codes, so a
discount with no new code costs no request. An active discount with no stored
codes is left to a sweep: the first refresh of a store reads only the codes
of its window, not every code of the shop.

| Run | Reads |
| --- | --- |
| `refresh` | Discounts updated since the cursor (two-minute lag; the first run starts at `schedule.start`), their new codes, and new codes of active code discounts whose codes are stored |
| `reextract` | Discounts updated in `[start, end)` and their new codes; the refresh cursor is untouched |
| `sweep` | Every discount and every new code. Run by hand: the first sweep of a large shop reads every discount once, an estimated one to one and a half hours for one shop with about 460,000 discounts |

A refresh reads only discounts changed since `schedule.start`, but orders
often use codes of older discounts. Run one `sweep` by hand before turning on
the refresh schedule, so every existing discount and code is stored.

Discounts and codes commit separately. A refresh reads codes of discounts
changed since the end of the last finished code read, less the two-minute
lag, even if a failed run already moved the discount cursor past them.

| Tables | Content |
| --- | --- |
| `discounts` | A discount version: type, title, value, minimum, limits, combining rules, `starts_at`, `ends_at` |
| `discounts__tags`, `discounts__classes`, `discounts__buyers`, `discounts__items`, `discounts__countries`, `discounts__metafields` | The children of a discount version |
| `discount_codes` | One row per redeem code: its discount, code text and creation time |
| `discount_observations` | One row per discount: the last read |
| `discount_batch_evidence` | One row per entity each time its records load; a run whose codes fail still leaves its discounts row |
| `shopify_discount_rejects` | Discount versions that failed the field contract |
| `shopify_discount_code_rejects` | Always empty: a code that fails the contract fails the run, because a code cannot be read again by its own ID |

To find what an order's code meant, match `discount_codes.code`, then take the
discount version whose `updated_at` is the latest at or before the order.
After a discount is deleted, Shopify lets a new discount reuse its codes, so
one code can belong to more than one discount. Prefer the discount whose
`starts_at` and `ends_at` cover the order.

The asset has one reject check, `open_discount_rejects`. Deleted discounts
follow the product rule: a discount whose `_observed_at` is before the latest
complete sweep with `entity = 'discounts'` no longer exists in Shopify. Only a
sweep finds codes added to a discount after it ended.
