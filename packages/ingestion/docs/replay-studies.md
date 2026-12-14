# Offline recovery and export studies

These are experiments, not new schedules, source settings or production
connectors. They use generated data only. Run the commands inside the
ingestion check image, offline with one pytest worker. Measurements below
use Linux arm64, Python 3.12, DuckDB 1.5.6, 2 CPUs and a 3 GiB container.
They include local setup, not a remote transfer or a serving warehouse.

## A busy Klaviyo day

**Decision: the existing daily interface is sufficient; a long, failing
read does not itself make durable progress.** Keep the connector stateless.
A page or a smaller request is not a saved interval. The reference consumer
can resume after a successful materialization, but not from the middle of an
unacknowledged day. Do not reduce the runtime allowance on this evidence.

Run `pytest -n 0 --log-cli-level=INFO tests/test_bounded_replay.py`.
The test exercises the actual run window, Dagster materializations, source,
pagination, merge and DuckDB destination. The checkpoint is a local test
file, **not** a mechanism in the shipped consumer.

- Without a prior read, the current planner and run window request
  00:00–12:00, then 00:00–15:00 after a restart. If two resources have
  materialized through 09:00 and one through 06:00, the next start is
  05:55, not 08:55. The end can still grow to 15:00.
- For the alternative, freeze the target at 12:00. Only the test caller
  splits on UTC instants with a three-hour **experiment** maximum. The
  overlap after restart is five minutes, included in that maximum. Run the
  steps both for events alone and for events, attributions and conversion
  profiles together. No full listings, membership snapshots or flow reports.

| UTC read, exclusive end | Result | Last acknowledged end |
| --- | --- | --- |
| 00:00–03:00 | Success | 03:00 |
| 03:00–06:00 | Empty success | 06:00 |
| 06:00–09:00 | Second page malformed | 06:00 |
| 05:55–08:55 | Write commits; acknowledgement lost | 06:00 |
| 05:55–08:55 | Same bounds replayed, includes late 05:59 row | 08:55 |
| 08:55–11:55 | Success | 11:55 |
| 11:55–12:00 | Empty success completes original target | 12:00 |
| 12:00–15:00 | Extension | 15:00 |

No step in the alternative publishes source coverage or declares a complete
day. The real gap check rejects a missing previous day; the consumer caps
coverage at the earliest unselected table. Local midnight to midnight spans
23 or 25 actual hours across New York clock changes; the same bound covers
both without a gap. Existing daily selection, stopped runs, lookbacks,
writer exclusion and snapshot semantics are unchanged.

Both selections reach the same five event IDs, times and profile references
as the clean 00:00–15:00 read, including 12:00 and excluding 15:00. The
three-resource case also compares every profile key and attribution link.
Eight attempts made nine events requests (including the rejected page)
instead of one clean read. Each selection read 21 hours of bounds including
the failed and unacknowledged attempts, plus five minutes of overlap. At
normalized-package publication, peak job payload bytes were 2,278 vs 2,699
for all three tables, 1,402 vs 1,593 for events alone. These are boundary
samples, not a disk guarantee. Bounded retries trade calls for a fixed
amount of repeated work. Terminated-worker recovery is tested separately
in `test_load_interruptions.py`.

**If sustained failures justify implementation:** under the same source
writer lock, store the frozen target and last contiguous acknowledged end
per connection, daily partition and selected table in durable consumer
storage. Include the selection/configuration identity. Resume from the
earliest required end with the normal overlap. Advance only after a durable
write, including empty successes. Keep incomplete records across failed or
stopped runs, discard them on a deliberate reset, and retire them only after
the normal materialization is durable. Nothing should self-restart a stopped
run. Run the existing gap and snapshot checks before publishing coverage.
Keep Dipper's daily history contract and do not expose sub-day jobs. The
experiment does not justify another scheduler, a default slice duration
or a change to the source boundary.

## Postscript: historical versions, not last file wins

**Do not ship yet.** [Postscript's S3 guide](https://help.postscript.io/en/articles/13563908-push-data-to-aws-s3)
describes Enterprise beta access, historical delivery first, then hourly
updates via Prequel. It does not establish the file contract tested here,
a completeness watermark, history depth or a right to read a bucket.
[REST](sources/postscript.md) already supplies subscribers, current IDs and
keywords. It does not list message history. This is a potential new dataset,
not a measured replacement for REST or its weekly deletion check.

`pytest -n 0 tests/test_postscript_delivery.py` builds two deliveries with
versioned synthetic definitions, subscribers, messages and actions. It
checks identity, format, completion, file list and prefix, deduplicates
identical references, then copies one Parquet object at a time. One file
has more rows than a DuckDB vector. A missing or unreadable second file
rolls back both the first file and the delivery receipt. A verified empty
manifest records a delivery, not a deletion. A missing one records nothing.

After two replays and late delivery of the older batch in separate database
sessions, the latest message is still the 11:00 version (11.25, not 10.25),
the subscriber is opted out, and 4,098 distinct actions total 40.98, the
same as an uninterrupted chronological load. Keeping only each incoming
batch's latest row would fail this test. Conflicting values at the same
version fail rather than relying on file order.

Require documented stable IDs and version order **for each entity**. Candidate
raw keys are account, entity ID and provider version, plus separate delivery
provenance. Stage one latest definition and subscriber per ID, one row per
message fact or action ID, retaining versions for history. Treat a missing
delta row as no information. Require explicit deletion and correction rules,
replacement identity, a complete file inventory, opt-out semantics and an
independent measure of delivery completeness before adopting this design.
Exclude phone numbers, message bodies and arbitrary properties. Classify
subscriber identifiers and consent history as restricted. Approval and
retention policy come before ingestion.

## Northbeam: replace only an identified complete delivery

**Do not ship yet.** [Northbeam lists granular touchpoint export](https://www.northbeam.io/pricing)
as an Enterprise capability. [The sales connector](sources/northbeam.md)
loads aggregate performance, not these interactions. Neither a dashboard
refresh nor a sales export defines touchpoint delivery. The tested CSV,
columns and inventory below are assumptions, not a verified provider schema.

`pytest -n 0 tests/test_northbeam_delivery.py` reads two objects for one
New York day and one for the next. A listed object outside the interval
is never opened. The same visitor, timestamp and campaign can occur twice
legitimately. Quoted commas, embedded newlines and non-ASCII text survive.
04:30 and 05:30 UTC fall on different local days in the example. Both
replays keep the exact multiset: counts 2 + 1 and 1, then 1 + 1 and 1
after a shorter, renamed correction. A missing sibling, wrong header,
truncated file or bad timestamp rolls back the correction. An explicitly
complete zero-row reissue clears only that slot. No listing never clears data.

Without a verified event ID, use account, delivery partition and stable
logical file slot, replacing all rows for that slot in one transaction.
A row ordinal is meaningful only inside one immutable version. Stage the
same event multiplicities, not attributed sales. A rename works only with
explicit replacement identity. Require an authoritative list, expected
counts or checksums, ordering of corrections, file date/time zone, first
available date, cadence, late-file policy and actual unit of completeness.
If only a complete **day** is attested, replace the whole day atomically.
An incomplete list cannot establish coverage. Keep the interaction instant
and approved campaign identifiers, not full URLs, referrers, query parameters
or free text. Visitor and order identifiers require restricted handling.

## File sizes and adoption conditions

Run each sample in a fresh process so one peak cannot mask the next:

```sh
for source in postscript northbeam; do
  for rows in 100000 200000; do
    pytest -n 0 -q --log-cli-level=INFO "tests/test_${source}_delivery.py" -k "measured and $rows"
  done
done
```

| Synthetic object | Rows | Peak process RSS (KiB) | Largest temporary object (bytes) |
| --- | ---: | ---: | ---: |
| Actions, Parquet | 100,000 | 248,452 | 402,547 |
| Actions, Parquet | 200,000 | 269,100 | 804,128 |
| Touchpoints, CSV | 100,000 | 220,880 | 5,100,030 |
| Touchpoints, CSV | 200,000 | 236,164 | 10,200,030 |

The local directory stands in for object storage. Both probes copy in
64 KiB blocks, spool one file, then let DuckDB scan it with one thread
and a 256 MB database memory setting. Scratch above counts that one copy,
not generated inputs, database pages or spill. RSS includes the test runner,
generation and verification. A bigger file needs more disk. The probes
neither bound all reader memory nor test remote paging, retries or access.
Only sizes and counts are logged. The semantics differ enough not to share
a file framework.

Neither source has an agreed first adopter or lane. Before delivery work,
verify the provider guarantees above on authorized, redacted examples,
agree the raw/staged contract, test privacy and deletions, and decide how a
developer chooses account, bucket, allowed prefix, time zone and first day
in Dipper. Require a scoped read-only credential through the existing secret
form, no credentials in chat, a way to inspect missing deliveries and a
manual replay before enabling any schedule. No source is enabled by these
experiments.
