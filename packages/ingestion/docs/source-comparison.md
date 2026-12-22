# Source comparison, 2026-12-22

Compared the clean rebuild's ingestion package at `d7f658fa8845` with this
repository at `cb226615887a` and the changes in this checkout. Used the import
at `ea85221` to distinguish later fixes from older code. Checked the source
declarations, extraction modules and shared loader against the 36 lanes in
`contract.json`. This is a code and offline fixture review, not a live data
reconciliation. No schedules, jobs, backfill controls or client values were
copied.

There are 20 shared connector families, one local-only family and two
reference-only families. Meta Ads has four local lanes and Shopify has 13.
Every other local family has one.

| Connector | Decision |
| --- | --- |
| BigQuery | Already marks reflected merge keys non-nullable and reads distinct keys. Protect against disjoint key lists. Keep the documented SQL history key so retries replace the same read. The reference's stock queries, report keys and test budget ledger are specific to a warehouse. |
| Extensiv | Already reads allocations, billing and package tracking. Keep nested charges, including the parent when all charges disappear, and the existing facility and quantity checks. |
| Fairing | Same extraction. Apply the shared protection against removing every eligible response. |
| GA4 | Same report model and extraction, including reporting-day windows. |
| Google Ads | Already includes the serving network in the daily ad key. Keep shared day handling and local error redaction. |
| Google Search Console | Same extraction for performance and sitemaps. |
| Google Sheets | Use the actual capture day and treat API nulls as blank. Ranges, header offsets, aliases, exclusions and empty schemas already supported. Keep displayed text and intentional empty replacements; the reference's SKU rule only applies to one catalog. |
| Gorgias | Pace attempts across a read, including retries. Pause at 75% reported usage or on HTTP 429. |
| Impact Radius | Same extraction. |
| Klaviyo | Add opt-in bounded event readers and paired ID scans, validate filters and snapshot pages. Keep conversion-profile batching across pages, aggregate-metric handling and existing metric/list selectors. Do not substitute a different set of activity, audience or reporting tables. |
| Loop Returns | Already extracts headers and both line sets from one read and checks child keys. Keep nested replacement so removed lines disappear. |
| Meta Ads | Preserve HTTP status and distinguish throttling from permissions across objects, insights, hourly and breakdown reads. Keep video lookups and redaction. A backfill floor belongs to the caller. |
| Northbeam | Already requests four breakdowns, returning metrics and lifetime normalization. Touchpoint CSV delivery is a different feed, not the sales API. |
| Okendo | Same extraction. |
| Postscript | Keep direct keyword and subscriber reads, including deletion checks. The reference replaces subscriber reads with a separate manifest-based Parquet feed. See [export studies](replay-studies.md). |
| Rivo | Limit reported coverage to the earlier of the filter precision and read time. Keep ID pagination. |
| Roster | Verify distinct reward counts, repair overlapping pages, restart once on a moving total. Retain small pages for slow accounts after repeated gateway timeouts. |
| Shopify | Apply search warning and internal-error handling in the shared client. Only add ID boundaries after a real ID; protect deletion checks per shop. Keep update windows rather than substituting a creation-only backfill. No change to report, inventory or finance schemas. |
| Snowflake | Local only. Its SQL key listings get the same deletion guard as BigQuery. |
| TikTok Ads | Keep the broader local asset and breakdown reads, shared calendar-day handling and response validation. No later extraction fix in the reference. |
| VeraCore | Validate lists, reject partial refusals, accept terminal null package pages, handle narrowly confirmed quiet ranges, split long server-limited reads and prefer assigned orders over waiting copies. Date current balances at capture. Existing product and cancellation handling covers repeated boxes and partial cancellations. |

The reference also has RetailNext and shipping invoice connectors. Neither
has a local counterpart. Like the separate Northbeam and Postscript file
feeds, they would require new source contracts, credentials and staging, not
changes to the existing readers. No new feed is registered by this work.
