# 0045: Let dbt jobs read the client project from its repository

Date: 2026-11-21

## Status

Accepted by the owner on 2026-11-21.
[0052](0052-keep-a-clients-dbt-project-in-transform.md) changes the default client project folder to `transform/`.

## Context

A client's transformations image copies its dbt project in when the image is
built ([0030](0030-ship-a-toolkit-with-one-deployment-per-client.md)), so a
change to a model reaches Dagster only with a new image. A tool that writes the
client's models for a person, such as Dipper, commits to the client repository
and needs the next build to read that commit, and a check of a draft needs to
read a commit that is not yet the repository's `HEAD`.

## Decision

When `ANALYTICS_CLIENT_REPO` names a git repository the transformations
containers can read, dbt jobs read the client's dbt project from one of its
commits: `HEAD` when the run starts, unless a run names another. A run writes
that commit's project folder to a scratch folder, installs its packages there
and runs dbt on it. Without the setting, jobs read the image's copy as before.

The commit is read with Dulwich, a pure-Python git library, so the images need
no git program. The repository is mounted read-only; a run never writes to it,
never reads uncommitted files, and refuses links and submodules in the project
folder.

`dbt_build` carries the startable tag, so a person or a tool may start a build
through Dagster's API, and `contract.json` lists it.

## Consequences

- A committed model change builds on the next run, with no image rebuild.
- The image still pins the toolkit version and its dbt package; a client
  project that needs a newer toolkit still needs a new image.
- The repository must be on the host and readable by the run containers' user.
  Keeping it current, such as by pulling, is the deployment's job.
- A run's log names the commit it built.
