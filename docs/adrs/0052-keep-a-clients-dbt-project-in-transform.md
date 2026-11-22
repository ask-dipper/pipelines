# 0052: Keep a client's dbt project in `transform/`

Date: 2026-11-22

## Status

Accepted on 2026-11-22 by the owner, who chose one client repository shape for
the toolkit and Dipper. Changes the default folder in
[0045](0045-let-dbt-jobs-read-the-client-project-from-its-repository.md); the
rest of that record stands.

## Context

A client repository holds the client's settings and its own dbt models
([0030](0030-ship-a-toolkit-with-one-deployment-per-client.md)). The sample
client kept the dbt project in `dbt/`. Dipper, which reads the same
repository to list marts and to write dbt models, keeps it in `transform/`.

The first client built from nothing on both tools needed a repository neither
template gave: the sample client's files with the dbt project moved, and a
setting to say where it had gone. A client that copied either template alone
got a repository the other tool could not run.

## Decision

- **The dbt project lives in `transform/`.** The sample client keeps it
  there, and a run that reads the project from the client repository looks
  there unless `ANALYTICS_CLIENT_DBT_FOLDER` names another folder.
- **The image path does not change.** The client's image still holds the
  project at `/opt/client/dbt`, where `DBT_PROJECT_DIR` points.
- **Dipper's files sit beside the toolkit's.** The toolkit reads none of them
  and checks none of them. Dipper writes the starting repository that holds
  both sets.

## Consequences

- One repository runs on both tools with no folder setting.
- A client repository made from the old sample moves `dbt/` to `transform/`,
  or sets `CLIENT_REPO_DBT_FOLDER=dbt`. No client is deployed, so nothing
  migrates.
- The toolkit's own dbt package stays in `packages/transformations/dbt`.
