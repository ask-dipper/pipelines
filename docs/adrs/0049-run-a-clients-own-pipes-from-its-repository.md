# 0049: Run a client's own pipes from its repository

Date: 2026-11-21

## Status

Accepted on 2026-11-21 by the owner, as part of the design for custom API pipes
in Dipper. Narrows
[0039](0039-focus-the-toolkit-on-source-pipelines.md): the toolkit still owns
its own pipes, and now also runs pipes a client owns.
Extended by [0050](0050-load-a-clients-published-pipes-on-a-schedule.md),
which loads a published pipe on a schedule. Amended by
[0061](0061-delete-data-through-named-jobs.md), which drops a check's scratch
dataset.
[0051](0051-run-a-pipes-python-in-a-process-of-its-own.md) extends the original REST-only check to isolated Python resources.

## Context

The toolkit ships a library of pipes, each tested and upgraded with the toolkit
version a client pins ([0036](0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md)).
A brand often uses a tool the library doesn't cover. Dipper will draft a pipe
for such a tool from the chat: dlt's REST API settings first, and a small
Python resource only where the settings fall short.

If every such pipe came to this repository, its owner would review, maintain,
scan and secure every brand's code and the hosts their keys reach, and one
brand's pipe would sit beside another's. The owner doesn't want that. A
pipe that more than one brand needs can still join the library as a preset,
through an ordinary pull request.

A dbt job already reads the client's project from a commit of its repository
([0045](0045-let-dbt-jobs-read-the-client-project-from-its-repository.md)),
so Dipper can check a draft on a branch before it is published.

## Decision

- **A client's own pipe lives in its repository,** as `pipes/<name>.yaml`
  (`ANALYTICS_CLIENT_PIPES_FOLDER` names another folder), read from a commit
  with Dulwich as dbt jobs read it. The client owns its code and its review;
  this repository never holds it.
- **The file is dlt's REST API settings** plus `hosts`, parsed at the trust
  boundary ([0016](0016-parse-data-at-trust-boundaries.md)). A secret is never
  written in the file: the sign-in names a value in the pipe's settings file,
  `<name>.json`, as `{setting: <name>}`. `base_url` uses HTTPS and one of the
  hosts, and no other value may hold an address or name a setting. Sign-ins
  are bearer, API key and HTTP basic. A pipe may not take a toolkit source's
  name. Python resources are refused until a later record allows them.
- **Requests go only to the listed hosts.** The pipe's session refuses any
  other host, and plain HTTP, before a request leaves the process, redirects
  and next-page links included. A deployment may add an egress proxy; the
  check holds without one.
- **`source_check` checks a draft.** Started by hand with a commit or branch
  and a pipe's name, it loads at most 1,000 rows from each resource within 10
  minutes into the scratch dataset `check_<name>`, replacing an earlier
  check's tables, as a fresh dlt pipeline whose state it drops. It reports the
  commit, the hosts and, for each table, its rows, columns and types and up to
  5 sample rows, as run metadata. Errors replace every secret value. It
  registers only where `ANALYTICS_CLIENT_REPO` is set, and `contract.json`
  lists it under `client_pipes`.

## Consequences

- A brand gets a pipe for any REST API without a toolkit release, and the
  toolkit's owner reviews only pipes promoted to presets.
- Sample rows are raw and may hold personal data. They stay in Dagster's run
  records and the scratch dataset; the tool that shows them decides who sees
  them. Nothing drops a scratch dataset yet.
- A client's pipe has no staging model from the toolkit; the client's dbt
  project stages it.
- Loading a published pipe on a schedule into its own `raw_<name>` dataset is
  the next step, and needs its own job and schedule from `client.yaml`.
