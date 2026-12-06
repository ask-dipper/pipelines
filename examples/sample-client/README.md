# Sample client repository

This folder is the template for a client repository. Copy it into its own Git
repository for each brand. A client repository holds the client's settings, dbt models and any
[custom pipes](../../packages/ingestion/docs/pipes.md). It builds on the toolkit's published images, at the
one version it pins, and needs no toolkit checkout
([ADR 0036](../../docs/adrs/0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md)).

The toolkit's own checks build and check this folder against the current
toolkit source, and its local stack runs it. Links into `../../` point to the
toolkit repository, so they break in a copy.

## Files

| Path | Contents |
| --- | --- |
| `client.yaml` | The client's settings: enabled sources, schedules, reporting time zone, warehouse and alert channels. Not secret; checked in |
| `toolkit.env` | `TOOLKIT_VERSION`, the one toolkit version the client runs |
| `Dockerfile.transformations` | The client's transformations image: the toolkit image plus `transform/`, with its dbt packages installed at build time |
| `transform/` | The client's dbt root project, which installs the toolkit's dbt package; see [`transform/README.md`](transform/README.md). Dipper reads the same folder ([one client repository](#one-repository-for-the-toolkit-and-dipper)) |
| `compose.yaml` | Builds the client image and defines the offline check service |
| `check` | Builds the image and runs the offline check |
| `.env.example` | Every secret and host-specific setting a deployment reads. Copy it to `.env`, which Git ignores |
| `.dockerignore` | Keeps `.env`, DuckDB files and dbt output out of the image |

`client.yaml` holds what is true of the client in every environment. Secrets
and host paths go in `.env` instead. See the
[client configuration file](../../packages/client-config/src/analytics_client_config/__init__.py) for every
key, and the [settings each service reads](../../deploy/compose/README.md#settings-each-service-reads).

## Check the client offline

```sh
./check
```

`./check` needs Docker and the toolkit image that `toolkit.env` names,
`analytics-transformations`. It needs no network, credentials or warehouse. It
builds the client image, then runs `analytics-check-client` in a container
with no network. The check installs the dbt packages, parses the project,
applies the toolkit's model checks, and runs `dbt build` on empty typed
tables, with every data test and unit test. It doesn't lint the client's SQL
style. See
[`analytics-check-client`](../../packages/transformations/README.md#analytics-check-client).

`./check` exits nonzero when a build or check fails, and names it. To check
another toolkit version without editing `toolkit.env`, run
`TOOLKIT_VERSION=<version> ./check`.

## Pin and upgrade the toolkit

`toolkit.env` holds the only pin. Each toolkit release lists its breaking
changes and upgrade steps in the toolkit's `CHANGELOG.md` and in its
[GitHub release](https://github.com/ask-dipper/pipelines/releases). To
upgrade, follow ADR 0036:

1. Build the new toolkit images in the toolkit checkout with
   `./scripts/platform local release v<version>`, and set `TOOLKIT_VERSION`
   in `toolkit.env`.
2. Fix anything the release notes list, then run `./check`. Then check against
   the client's development target.
3. Stop scheduled runs, deploy the new version, and run any data change the
   release needs.
4. Resume schedules and confirm that the next run succeeds.

To run the newest changes before their release, pin `TOOLKIT_VERSION=nightly`
and build its images with `./scripts/platform local release nightly`, after
`git fetch --tags --force origin`. Nightly passed only the checks its changes
need, and its upgrade steps are the `## Unreleased` entries its prerelease
lists. Build it again to move to a newer nightly.

Upgrade one client at a time. To roll back, redeploy the previous version.
When a release notes that it changes stored data, fix forward instead.

## Add dbt models

Add models under `transform/models/` in the client's own project, `sample_client`.
The toolkit's sources, staging models and macros come from the
`analytics_toolkit` package:

- Select toolkit models with `ref('stg_shopify_orders__orders')`. Call toolkit
  macros with the `analytics_toolkit.` package prefix.
- Keep `macros/generate_schema_name.sql`. It applies the toolkit's schema rule,
  `<DBT_NAMESPACE>_<layer>`, to client models.
- Follow the toolkit's rules for client models: layer names (ADR 0022), model
  and column declarations, and a PII decision for every column. The
  transformations check enforces them.
- Change a toolkit model's settings from `transform/dbt_project.yml` under
  `models: analytics_toolkit:`. The root project's settings win over the
  package's own.

Run dbt through `analytics-dbt`, not `dbt`. It passes the sources and reporting
time zone from `client.yaml` to dbt.

## One repository for the toolkit and Dipper

A client that also runs [Dipper](https://github.com/ask-dipper/dipper) keeps
one repository for both
([ADR 0052](../../docs/adrs/0052-keep-a-clients-dbt-project-in-transform.md)).
The toolkit reads `client.yaml`, `toolkit.env` and the dbt project in
`transform/`. Dipper reads the same `client.yaml` and `transform/`, and adds
its own files beside them: `dipper.config.yaml`, `access.yaml`, `cube.js` and
the Cube model in `model/`. Dipper's `pnpm client:new` writes a starting
repository with both sets of files.

A client that keeps its dbt project in another folder names it in
`CLIENT_REPO_DBT_FOLDER` and copies that folder in its
`Dockerfile.transformations`.

## Run the client on the toolkit's local stack

From a toolkit checkout, point the local stack at a client repository and its
`.env`:

```sh
CLIENT_DIR=/path/to/client ANALYTICS_ENV_FILE=/path/to/client/.env \
    ./scripts/platform local up
```

The stack builds the client's image from a toolkit image built from that
checkout, not from the pinned version. Deployment on a client VM is
[Roadmap](../../ROADMAP.md) Phase 4.
