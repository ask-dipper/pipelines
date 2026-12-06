# 0061: Delete data through named jobs

Date: 2026-11-27

## Status

Amended by [0062](0062-read-seeds-and-snapshots-from-every-layer.md):
`dbt_model_drop` also drops a removed seed or snapshot.
[0072](0072-protect-client-models-when-dropping-source-staging.md) requires a
current project ownership check before dropping source staging.

Accepted on 2026-11-27 by the owner, so a source turned off can start over
when it is turned on again. Amends
[0041](0041-publish-source-coverage-from-ingestion.md): a source's coverage
can go back to unknown once its data is deleted. Amends
[0049](0049-run-a-clients-own-pipes-from-its-repository.md): a check's
scratch dataset is now dropped.
[0065](0065-trim-history-through-reviewed-named-jobs.md) extends deletion to bounded history trims; [0068](0068-name-a-google-sheets-tab-by-its-id.md) adds deletion of a removed Google Sheets table.

## Context

A person running Pipelines turns a source on and off in `client.yaml`, and
adds and removes the client's own dbt models and pipes, but no job deletes
what those leave in the warehouse. Turning a source off stops its loads and
its staging,
and leaves everything it loaded: the raw dataset, the staging views over it,
dlt's record of where the load stopped, its coverage, and Dagster's record of
the partitions it loaded. Turned on again, the source resumes from that state
instead of starting over. A dbt check builds a draft in a scratch namespace,
and `source_check` loads a sample into `check_<name>`. Neither is dropped:
0049 says so. A model taken out of the client's project leaves its table.

Deleting these by hand takes a warehouse login, knowledge of where each
target keeps a source's data, and care not to delete what a running load or a
model still uses. The toolkit already knows each source's dataset, staging
and assets, and a caller should name what to remove, never send SQL or
relation names. `raw_look` ([0055](0055-look-at-a-raw-dataset-through-a-job.md))
already shows the pattern: a job that works with the toolkit's own
credentials, started by hand or through Dagster's API.

The startable mark is for jobs that are safe to repeat. A deletion by name
is: run twice, the second run finds nothing left and says so. What makes it
unsafe is deleting something still in use, so each job refuses that itself,
whoever starts it.

## Decision

Whatever a job creates, a job of the toolkit's own deletes. Each takes a name,
never a table or SQL, works out from the toolkit's own definitions what that
name owns, and deletes nothing else.

| Job | Setting | It deletes | It refuses while |
| --- | --- | --- | --- |
| `source_drop` | `source` | The source's raw dataset, its staging views, dlt's state for it, its coverage records, and its assets' materializations in Dagster | `client.yaml` turns the source on, or a run of its jobs is queued or running |
| `source_check_drop` | `name` | The scratch dataset `check_<name>` | A `source_check` run of that name is queued or running |
| `dbt_check_drop` | `name` | The scratch namespace a `dbt_check` of that name built in, every schema of it | A `dbt_check` run of that name is queued or running |
| `dbt_model_drop` | `model` | The model's relation in the client's namespace | The project at the client repo's latest commit still has the model |

- **A source by its name.** `source` is the block's name as `client.yaml`
  names it, such as `shopify_orders` or `bigquery.goodday`, or a client pipe's
  name. The job finds the source's dataset, staging and assets from the
  toolkit's registry of sources and the client repo's pipes, not from the jobs
  Dagster has loaded, so it works once the source is off. A name the toolkit
  doesn't know is refused.
- **Coverage goes back to unknown.** `source_drop` deletes the source's rows
  from `pipelines.coverage_records`, so the coverage view has no claim for
  it. This is the one way a source's coverage moves backwards: its data is
  gone, so no claim stays true. A load after that publishes its first claim
  as a new source does.
- **Dagster forgets the partitions, not the runs.** `source_drop` wipes the
  materializations of the source's assets, so a history load sees every day
  as missing. Past runs stay in Dagster as a record.
- **A client's pipe** also loses its scratch dataset `check_<name>` with
  `source_drop`, since a diagnosis of the published pipe writes there.
- **Only the client's own models.** `dbt_model_drop` refuses a model of the
  toolkit's dbt package. It holds the `dbt_project` exclusive resource, as
  `dbt_build` does, so it never runs during a build.
- **Lanes.** `source_drop` and `dbt_model_drop` write the warehouse beside
  loads and builds, so they queue in the work lane. The two scratch drops
  queue in the check lane, beside the checks whose output they remove.
  None retries.
- **Startable, and never a load.** Each is marked startable, with a
  description and its setting, so a person can start it in Dagster and a
  caller through its API. `contract.json` lists each under its name, so a
  caller knows them as deletions and never offers them as loads. Who may start
  one is the caller's decision, as for `raw_look`.
- **On the local target,** where each source loads a DuckDB file of its own,
  `source_drop` deletes that file.
- **The report** is run metadata: what the job deleted, by kind, or why it
  refused.

### Clarification (2026-12-02)

On local DuckDB, staging belongs to the source even though dbt keeps it in a
separate file. Drop its staging there; keep shared staging while another
enabled connection uses it. A successful run lists what it deleted in output
metadata. A refused run exposes the reason in Dagster's failure description,
so a caller can show it without reading log text. No separate reason code is
required.

### One rule for a job that writes a source's data (2026-12-06)

Every job that deletes or rewrites a source's data while the source is on
(`source_table_drop`, `source_history_trim` and `raw_upgrade`) holds the
source's exclusive resource the same way, through `kit.dagster.hold`. Its
value is the source's `analytics/exclusive-resource` tag, the one its loads
carry (`resource_tag`). No caller has to set the tag:

- A run started with the tag was ordered by Dagster's queue against every
  other run with it, so it refuses only a run of the source that is
  starting, running or canceling.
- A run started without the tag takes it as its first step. The queue let
  it start without comparing it with the source's runs, so it also refuses
  any that is queued. Once it holds the tag, the queue keeps a later load
  waiting behind it, so no load can start between its check and its write.

`source_drop` runs with the source off and holds the `dbt_project` resource,
so it does not take the source's tag; it refuses while any run holds it.

## Consequences

- A source, a check or a removed model can be cleaned up by name, with no
  warehouse login and no relation names from the caller.
- Anyone who can start a job in Dagster can delete a turned-off source's data.
  The refusals protect what is in use; nothing protects a turned-off source's
  data from a deliberate drop. Access to Dagster's API matters more again, as
  it did with `raw_look`.
- A source turned on again after `source_drop` loads from its configured
  start, as far back as the tool still keeps its data, which may be less than
  before.
- Coverage is no longer append-only in every case. Readers still rely only on
  the view, so nothing they read changes shape.
- Scratch that nobody drops stays until someone starts a drop for it. Dropping
  scratch after 7 days is not built.
