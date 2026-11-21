# 0050: Load a client's published pipes on a schedule

Date: 2026-11-21

## Status

Accepted on 2026-11-21: the owner asked for scheduled loads of published
pipes, the next step [0049](0049-run-a-clients-own-pipes-from-its-repository.md)
names. Extends 0049.

## Context

Since 0049 a client keeps pipes of its own as `pipes/<name>.yaml` in its
repository, and `source_check` loads a sample of a draft into a scratch
dataset. Dipper drafts a pipe, checks it, and has an admin publish it by
committing the file to the repository. Nothing loaded a published pipe after
that, so a client's pipe never delivered data.

A scheduled load has to fit what is already decided. The client owns the
pipe: this repository never holds or scans it (0049). `client.yaml` names
every cadence, and a schedule carries tags that let a tool change it
([0040](0040-schedule-sources-by-lane.md),
[0046](0046-tag-the-schedules-client-yaml-times.md)). Dipper lists loads by
the `analytics/startable` tag ([0042](0042-ship-a-contract-with-each-release.md)).
And a mistake in one client-written file should not stop the toolkit's own
loads.

## Decision

- **`client.yaml` lists the pipes that load.** A top-level `pipes` mapping
  names each one; `pipes.<name>.schedule.refresh` gives its cadence. A listed
  pipe without a schedule loads only when started by hand. A name follows
  0049's rule and may not be a toolkit source's, `shopify`, or one of the
  client's BigQuery connections, whose settings file or raw dataset it would
  share. `contract.json` publishes the block's shape as `pipes.<pipe>`.
- **Each listed pipe gets a job and a schedule,** `pipe_<name>_load` and
  `pipe_<name>_refresh_schedule`. The job is startable, never overlaps itself,
  is not retried in place, and is stopped after an hour. The schedule starts
  stopped, runs in the reporting time zone, skips a tick while a run is
  active, and carries the cadence tags with the setting
  `pipes.<name>.schedule.refresh`.
- **One lane for every pipe: hourly.** A pipe may run hourly, daily or
  weekly. The toolkit knows neither a pipe's cost nor its tool's limits, so
  it offers nothing faster.
- **A run loads the published version,** the pipe file at the client
  repository's latest commit, read with Dulwich when the run starts. A draft
  lives on a branch of its own and is never read. Nothing is copied or kept:
  the next run after a publish loads the new version.
- **The same rules as a check.** The file is parsed at the trust boundary,
  each secret comes from the pipe's settings file by name, and the session
  refuses every host the pipe doesn't list, redirects and next pages
  included. A check and a load build their source with one function. Errors
  replace every secret value.
- **It loads into `raw_<name>`** and keeps its dlt state, so an incremental
  cursor resumes and each resource writes as its `write_disposition` says. The
  state is scoped to the pipe's hosts: a pipe pointed at other hosts starts
  over.
- **Definitions read only `client.yaml`.** The pipe file and its settings
  file are read when a run starts. A pipe that is missing, unpublished or
  breaks a rule fails its own run with the reason; the other loads still
  register and run. Listing pipes where `ANALYTICS_CLIENT_REPO` is unset stops
  definitions loading, as a missing settings file does for a toolkit source,
  since that is the deployment's mistake, not the pipe's.

## Consequences

- A published pipe delivers data like any other source: its load shows where
  loads are listed, a person switches its schedule on, and the cadence
  changes through the same tags. A successful run counts as a load for
  `dbt_build_after_loads`, and a failed one alerts through Slack.
- Publishing takes two changes to the client repository, the pipe file and
  its listing in `client.yaml`, and a reload of the code location. A tool
  should commit the file first, so the load never registers ahead of it.
- A pipe publishes no coverage: nothing says how complete its data is until a
  later record decides how a pipe reports that.
- A pipe's raw tables have no column contract and no staging from the
  toolkit; the client's dbt project stages them (0049).
- Production deployments must mount the client repository for the ingestion
  service before a client lists a pipe; the host Compose file does this for
  local and development today.
- Renaming or unlisting a pipe leaves `raw_<name>` and its state in place.
