# Loop Returns headers
`analytics_ingestion.loop_returns` provides the manual
`loop_returns_dlt_snapshot` job. The code location registers it when
`client.yaml` lists `loop_returns`. It has no schedule. The job selects a full-history header snapshot in six-hour
creation-time windows. Each completed window commits to an unpublished candidate
dataset using dlt merge and native source state. Only a complete, validated
candidate replaces the maintained snapshot.
It does not ingest customer, address, tracking, or return-line fields.

The default dataset is **`LOOP_RETURN_HEADERS_RAW`**. Keep it separate from any
wider returns table: a header-only replacement must not replace that table. The `returns` table
holds shop identity, return and Shopify order IDs, state, timestamps, currency,
and six exact-decimal amounts. `return_snapshots` holds load evidence. The source
uses dlt replacement with `insert-from-staging`. It rejects conflicting duplicate
IDs, a new empty snapshot after a nonempty snapshot, and removals above the
configured count limit. The guard reads destination rows, not a second ID
inventory in dlt state. A destination with another shop is rejected. A local
advisory lock also prevents concurrent runs that share the state root.
The job carries the `loop-returns` exclusive-resource tag, so the run queue
serializes Loop writers.

## Recovery, progress and limits

The candidate uses `<LOOP_RETURNS_DATASET>_candidate` in the same destination and
its own `loop_returns_dlt_<environment>_<shop>_candidate` pipeline in the kit
state folder, `<state root>/loop_returns/<environment>/`. It contains only the
same parsed header columns, never raw customer payloads. No dbt source or model
reads the candidate. Completed window rows and their native dlt checkpoint
survive a killed step; pending packages finish before destination synchronization
or another extraction. A rerun resumes the original frozen cutoff, not a new
cutoff silently combined with earlier windows. Changed shop, target, history
bounds or window size are rejected while work or publication acknowledgement is
unfinished, except that an explicit `restart_candidate` may correct history bounds
while keeping the same shop, destination, dataset and window size. Pending packages
finish against that unchanged target before rebuilding. A restart never redirects
pending work to a different destination. After publication and acknowledgement
complete, a new scope can start.

Progress logs report the snapshot ID, phase, current date bounds, completed/total
windows, committed row count and elapsed seconds. Request counts cover completed
windows, not discarded attempts. The Dagster step has a five-minute process
watchdog, including loading; the job also carries Dagster's runtime-limit tag.
A blocked worker is killed rather than allowed to run indefinitely. Dagster may
take additional time to record the failure and clean up its run container.
There is no automatic retry: inspect progress and explicitly rerun the same job.
The unfinished window may be fetched again; completed windows are not fetched
again. Retain durable dlt state and pending packages when investigating a failure.

After every window commits, SQL checks candidate counts/identity and compares
removals with the actual maintained table. Promotion streams the validated rows
through the existing `insert-from-staging` replacement rather than collecting the
entire history in Python memory. Successful publication is acknowledged in native
dlt state. A retry after publication but before that acknowledgement finishes it
without extracting the day again. The candidate is retained until the next
snapshot's first committed window replaces it. This is not point-in-time vendor
snapshot isolation or proof of a business freshness target.

A candidate rejected for an empty result, excessive removals, or conflicting
identities needs a fresh source read after the upstream problem is resolved. Set
`ops.raw__loop_returns__loop_returns_raw.config.restart_candidate: true` for that
manual run (or `ops.loop_returns_recovery_trial.config.restart_candidate: true`
for a trial). This finishes pending dlt packages first, then starts a new candidate
from the configured history start. The replacement still passes every publication
guard; rejected candidate data never replaces the published table. Do not delete
state or increase the removal allowance merely to bypass a rejected candidate.
Leave this option false on ordinary interruption retries to preserve progress.

## Isolated one-day development trial

`loop_returns_dlt_recovery_trial` runs the same maintained code for one completed
UTC day, supplied as `ops.loop_returns_recovery_trial.config.day` (`YYYY-MM-DD`).
It refuses production and future days. It uses
`<LOOP_RETURNS_DATASET>_trial_YYYYMMDD` plus that dataset's `_candidate` schema and
separate `loop_recovery_trial/YYYYMMDD` working state inside the Loop state folder. It never materializes the
maintained Loop asset or changes its dataset, and has no schedule. It retains the
same exclusive-resource tag and five-minute worker limit as the normal job.

To verify recovery after release, launch the trial through development Dagster,
wait for a `window_committed` log, cancel that run, and verify it has stopped.
Launch the same day again. Verify the `resumed` count, no repeat of committed
windows, unique identities, all selected header fields against a fresh bounded
API read, and the absence of any maintained-data change. Do not launch the
full-history job or expand the range as part of this trial. DuckDB recovery checks
pass locally. A trial validates only its one day, not historical throughput or
reporting freshness.

Required configuration in `client.yaml`, under `sources.loop_returns`:

- `shop_id`: Shopify Shop GID for this source.
- `history_start`: offset-aware whole-second instant where the snapshot
  starts; no default.
- `max_removed_rows`: maximum removed IDs per snapshot; default 0.
  Review confirmed upstream deletions before setting a positive allowance.

Required environment:

- `ANALYTICS_ENVIRONMENT`: explicit `local`, `development`, or `production`; `ci`
  is refused. Local runs load `<state root>/loop_returns/local/loop_returns.duckdb`.
- `loop_returns.json` in `ANALYTICS_SOURCE_SECRETS_ROOT`: JSON object with
  `api_key`; never commit it.
- `ANALYTICS_INGESTION_STATE_ROOT`: absolute durable state root shared by every
  source; defaults to `/var/lib/analytics/ingestion`.
- `LOOP_RETURNS_DATASET`: separate header dataset; default as above.
- Development and production also require the warehouse settings that
  `client.yaml` selects (see [Adding a source](../adding-a-source.md#adding-a-source)).

A bounded read-only sample should match the default unpaged response by return
ID before the first full run. A sample does not prove shop identity, historical
coverage, or currency basis for all returns. The client requests paginated responses with
750 rows per page. It follows only validated same-origin page URLs and rejects
missing pagination markers, cycles, and out-of-window rows. One narrow exception
handles the live API's bare `[]` response for an empty initial window. Nonempty bare arrays and bare empty continuation
pages still fail rather than certify a partial result. Snapshot removal guards
still apply, so empty windows cannot silently erase an earlier loaded snapshot.
Windows that exceed
the 100-page bound split; the minimum window is one hour. Dagster runs plan
six-hour windows, so a run stopped at the five-minute limit loses at most one
window of reads. These checks follow
vendor documentation, offline fixtures, and the bounded live sample above.
Confirm the response shape, next-page date behavior, history boundary, shop
identity, and full-history request cost before the first real run. No deployment,
schedule, historical load, or production use accompanies this implementation.

Loop header runs stay opt-in and manual; deploying the wiring does not load or
schedule a snapshot.
