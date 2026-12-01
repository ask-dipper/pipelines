# Docker Compose deployment

Owns container builds, service wiring, and explicit environment selection.
The platform dispatcher requires host Python 3.10 or newer (standard library only).
Use the repository-root `scripts/platform` dispatcher; `help` lists commands.

| Target | Files | Backend |
| --- | --- | --- |
| local | compose.yaml + host.yaml + local.yaml | Offline fixtures and metadata-only scaffold |
| ci | compose.yaml + ci.yaml | Offline checks; Compose services publish no ports |
| development | compose.yaml + host.yaml + development.yaml + the warehouse's overlay | The client's real warehouse, from this machine; see [development](#development-target) |

`compose.yaml` holds every service, including the package check services.
`host.yaml` publishes the loopback ports and mounts your source settings folder
and Slack webhook file; only targets that run on your machine use it.
`local.yaml` adds local raw-file loading, `ci.yaml` only slows CI's startup
probes, and `development.yaml` requires the settings folder.

The `local` target reads the ignored `deploy/compose/.env.local` when it exists
and otherwise the fixture-only `.env.local.example`; the `ci` target always uses
the example. The `development` target reads the ignored
`deploy/compose/.env.development` and stops if it is missing. Set
`ANALYTICS_ENV_FILE` to choose another file.
Each checkout gets its own local stack, named `analytics-<checkout folder>`
(for example `analytics-pipelines`), so worktrees do not share volumes or a
network. Set `ANALYTICS_PROJECT` to choose another name, and
`DAGSTER_PORT`/`DOCS_PORT` to select different local ports.

## One configuration path for code locations and runs

Declare runtime settings and mounts once on the owning Compose service.
`scripts/platform` resolves Compose, then `scripts/run_context.py` generates
Dagster's container context for services with `DAGSTER_CURRENT_IMAGE`.
Run containers receive the same explicit environment values and volume targets,
including read-only mounts and environment-specific named volumes. JSON values
and literal dollar signs survive serialization. Do not maintain embedded
`DAGSTER_CONTAINER_CONTEXT` JSON or add source settings to the control plane.
The launcher's shared environment values remain launcher-owned; its metadata
password is never copied into the generated context.

Nonempty `*_PATH` and `*_ROOT` settings must point inside a declared mount.
Missing mounts, unsupported mount options and manually supplied contexts fail
configuration rendering before services change. Source-specific required values
and activation checks stay in the owning package. Settings are not credentials:
keep credential contents in mounted files, not environment values, because
Dagster stores the generated context as location metadata.

Use `scripts/platform`, including its `compose` command, rather than invoking
Docker Compose directly. The raw YAML intentionally has no run-container context.
Rendering uses an owner-only temporary file and removes it after the command.
`config` can print resolved settings, as before; use `config --quiet` for checks.

## Run concurrency

Dagster runs one run that opens the warehouse at a time on a DuckDB target,
which protects its shared DuckDB file, and four on DuckLake and Snowflake
targets, where loads of different sources, a build and a check of a draft run
together. On every target a rules check of a draft (`dbt_rules`), which opens
no warehouse, runs beside them. `DAGSTER_HOME` picks the instance file that
sets these numbers: `compose.yaml` gives `instances/duckdb`, and
`ducklake.yaml` and `snowflake.yaml` give `instances/concurrent-writers`
([ADR 0059](../../docs/adrs/0059-run-ducklake-loads-together.md),
[ADR 0060](../../docs/adrs/0060-check-a-drafts-rules-beside-any-run.md)). Increasing it requires a measured, reviewed change.
Each run also queues in a lane: `work` takes at most three places and `check`
one, so a check never waits behind loads alone
([ADR 0057](../../docs/adrs/0057-run-loads-of-different-sources-together-where-the-warehouse-allows.md)).

The shared Dagster configuration also serializes jobs with the same
`analytics/exclusive-resource` run tag, so the limit holds per resource if
capacity grows. Same-dataset ingestion remains exclusive through both
queue admission and the owning package's recovery lock. See the
[control-plane guide](../dagster/README.md) for the execution contract.

## Commands

```sh
./scripts/platform local config --quiet
./scripts/platform local check
./scripts/platform local up
./scripts/platform local smoke
./scripts/platform local down
```

Application images contain installed packages rather than editable source.
Builds precompile Python bytecode in the dependency environments, so non-root
check and runtime processes do not repeatedly compile the same imports.
Checks use separate images and run offline. The transformation image includes
a separately locked `/opt/lineage` environment for Colibri; incompatible SQL parser dependencies do
not enter the Dagster/dbt environment. Ingestion does not install that tool.

In the transformation image, dbt writes its artifacts to
`/var/lib/analytics/artifacts/dbt` and its logs to
`/var/lib/analytics/artifacts/dbt-logs`, on the artifacts volume. The docs site
does not mount that volume. dbt errors can contain data values, so do not
serve these files or copy them into tickets.

Checks run two at a time, each in its own container with a 4 GiB memory limit
or less; ingestion and transformations run their tests on four workers: ingestion and transformations first, then client-config and the sample
client. Every package's status is
collected, so one failure cannot hide another. Output is grouped by package.
Focused checks still run only the selected package. Transformation tests use
one process so shared dbt builds and parsed manifests are reused across the suite.

GitHub runs these checks on a GitHub or Blacksmith runner ([CI checks](#ci-checks)).
`./scripts/platform ci check --base origin/main`
asks the change router (`scripts/ci_docs.py`) which checks the working tree
needs compared with that commit, including uncommitted and untracked files.
It checks links in the changed documentation and runs only the selected
package checks. When the router also selects integration, it says to run
`./scripts/platform ci verify --base origin/main`. This keeps package selection
and adds the complete integration checks. Naming a package still runs that
package, using the router's dbt selection:

| Changed paths | Required lanes |
| --- | --- |
| Recognized documentation only | Documentation and script validation |
| `packages/NAME/tests/` only | Selected package checks |
| Other files under `packages/NAME/` | Selected package checks plus full integration |
| Shared tooling, deployment, unknown paths, or missing history | All packages plus integration |

Within the transformations check, tests that execute the real dbt project run
only when the change can affect them ([ADR 0026](../../docs/adrs/0026-scale-dbt-checks-with-the-change.md)).
The router chooses the dbt tests for that check:

| Changed paths | dbt project tests |
| --- | --- |
| No dbt-affecting path, such as Dagster, ingestion, or deployment timing | None |
| dbt `models/`, `macros/`, `tests/`, `seeds/`, `snapshots/`, `analyses/`, or Python test modules | Changed: tests whose dbt nodes or test code differ from the PR base |
| Package Python source, other dbt project or package files, dependencies (including `client-config` runtime files), sample-client fixtures, the check image, or check scripts | All |
| Missing history | All |

For changed dbt tests, the check extracts the base commit's
`packages/transformations` into a temporary folder and compares with it.
Without `--base`, `ci check` and `ci verify` run every package and every dbt
test and check every Markdown link. Pushes to `main` and manual GitHub runs
use this full check. Run it before merging a dbt-affecting change too
(ADR 0026).

Mixed changes take the union of required lanes; renames consider both paths.

Dagster code-location and daemon checks run every 60 seconds after each check
finishes, with three consecutive failures marking a service unhealthy. These
CLI checks load Python packages and can consume a full CPU thread for several
seconds even on an idle stack. Readiness and liveness tests, timeouts, and
startup grace periods are unchanged. Failure detection takes roughly three to
four minutes, including check time and timeouts.

During startup, health checks probe every second except CI's Dagster
code-location and daemon probes, which run every ten seconds. Those expensive
Python probes compete with startup for CPU; CI accepts a longer readiness wait
rather than repeating them every second. The checks, timeouts, retries and grace
periods stay the same. All probes return to their steady-state intervals after
startup. Docker Engine 25 or newer is required for `start_interval`. Serialized
pipeline writes are unchanged.
Local commands build by default.
Only use `--no-build` after building the current checkout; local tags do not prove
freshness. The package command requires selected prebuilt images and disables pulls.

On macOS, Docker's credential helper must be on the shell path. If pulls fail
with `docker-credential-desktop` missing, add Docker Desktop's
`/Applications/Docker.app/Contents/Resources/bin` to the path.

On Linux, set `DOCKER_SOCKET_GID` to the group that owns `/var/run/docker.sock`
(use `stat -c '%g' /var/run/docker.sock`). The control-plane containers use this
supplementary group to launch runs as non-root users.

## CI checks

`.github/workflows/check.yml` first runs a small `pick-runner` job on
Blacksmith's `blacksmith-2vcpu-ubuntu-2404-arm` runner. It reads the
organization's GitHub Actions minutes for the month from the billing API,
using the `ACTIONS_BILLING_TOKEN` organization secret. Below 2,900 of the
3,000 included minutes, `check` runs on GitHub's `ubuntu-24.04` runner. At
or above that, or when the token or the API fails, it runs on Blacksmith's
4-core ARM runner, `blacksmith-4vcpu-ubuntu-2404-arm`, which uses Blacksmith's
free monthly minutes and then paid ones. Both use the same Ubuntu image with
Docker; `check` installs Compose 5 for the machine's architecture. A manual run
can choose the runner with its `runner` input. `start-automerge` and
`automerge.yml` still run on the organization's own runners.

`check` first scans the full history for secrets with gitleaks, using
`.gitleaks.toml`. Pull requests run `ci verify --base` when the change router selects
integration and `ci check --base` otherwise. Integration does not rerun unrelated
package checks. Pushes to `main` and manual runs still run every check through
`ci verify`. Each run uses its own Compose project, so cleanup removes its
volumes.

`.github/workflows/automerge.yml` squash-merges a pull request labelled
`automerge` once `check` has passed on a head that contains `main`. When a
labelled pull request is behind, it merges `main` into the branch, one pull
request at a time, and starts `check.yml` as a manual run, which runs every
check. A manual run of `check.yml` starts `automerge.yml` once `check` passes,
because a check automerge started does not wake it when it ends. Drafts and
unlabelled pull requests are left alone.

Running the same checks locally is optional, for faster feedback while
iterating. For package changes, start with
`./scripts/platform ci check --base origin/main`, which runs the checks the
change needs, or name a package: `./scripts/platform ci check ingestion`
(or `transformations` / `client-config` / `sample-client`).
For container, dependency, deployment, or orchestration changes, run the full
flow from the repository root:

```sh
./scripts/platform ci verify
```

ShellCheck must be installed on the host.
Shared script lint and regression checks live in `scripts/validate-scripts.sh`,
called by this command. This includes CI routing tests. Every `ci check` and
`local check` first runs `scripts/raw_columns.py`, which compares ingestion's raw
column names with the dbt source declarations
([raw schema snapshots](../../packages/ingestion/README.md#raw-schema-snapshots)),
and `scripts/contract.py`, which fails when `contract.json` differs from the
packages' contract records
([ADR 0042](../../docs/adrs/0042-ship-a-contract-with-each-release.md)).
It also runs `scripts/check_suppressions.py`, which requires a reason on every
suppression and holds each file's count within `suppressions.json`, and
`scripts/uncollected_tests.py`, which fails a tracked `test_*.py` or
`*_test.py` that no test run collects, and `scripts/check-size.sh`, which
holds each file's excess over the size limits within `size-limits.json`.
Package tests run offline (`pytest-socket`), in the `America/New_York` time
zone, and treat warnings as errors.
The command runs lint, configuration validation (the `ci` target, and the
`development` target with fixture values), package checks, startup, and smoke
tests. It detects the Linux Docker socket group unless already set, prints
service logs, and removes services on exit while preserving the failing exit
status. Cleanup also removes the project's Dagster run containers. The `ci`
Compose services publish no ports and use the `analytics-ci` project by default,
which retains its named volumes. Set `ANALYTICS_PROJECT` to a distinct name for
simultaneous CI stacks; cleanup removes that project's services and named volumes.

The ingestion check uses one DuckDB query thread for its small offline fixtures;
loader workers still exercise concurrent writes. This setting applies only to
the check service, not to source runs. Transformations tests run serially to
avoid repeating dbt imports and shared fixture builds in separate workers.
Python dependencies compile their bytecode during image builds, so non-root
check and run processes reuse it.

Local checks use the Docker host's native architecture, so an ARM64 Mac does not
verify AMD64 behavior.
Report any checks that could not run. Documentation-only changes need path,
link, and instruction-symlink checks rather than starting the stack.

## Documentation-only changes

Changes confined to recognized
documentation paths check local Markdown link targets and tracked symlinks without
building images or starting services. The allowlist covers Markdown under `docs/`,
canonical agent instructions, package/deployment READMEs and instruction guides,
and the root README and engineering standards. Unknown paths, empty diffs, and
unavailable Git history run the full platform checks. Mixed changes select the
union of lanes described above. Both sides
of renames participate in routing.

Link checks inspect changed Markdown files (every tracked Markdown file when
there is no base), resolve instruction symlinks to their
canonical files, and validate local inline and reference targets. External URLs,
heading anchors, and fenced and inline code examples are excluded. This is an offline path
check, not a complete Markdown renderer or external link crawler.

Run the routing regression tests with `python3 scripts/test_ci_docs.py` and check
a commit range with `python3 scripts/ci_docs.py BASE HEAD` (or `BASE` alone
for the working tree). These lightweight
Git-based checks use the host's Python standard library and Git; package checks
continue to run in their isolated containers.

## Persistent state

| Volume | Owner | Recovery |
| --- | --- | --- |
| postgres | Dagster metadata | Back up and restore PostgreSQL before relying on remote operation |
| artifacts | Dagster artifacts and compute logs | Retain or back up required run evidence |
| ingestion-state | dlt pipeline working state; local raw DuckDB files, one per source | Define destination restoration and interrupted-load recovery per source. Local transformations mount it read-only (ADR 0029) |
| working | Ingestion/dbt writable DuckDB database | Rebuild from declared source checkpoints and transformations |
| docs | dbt documentation page for the docs site | Rerun the `dbt_docs` job |
| docs-state | Caddy's state | Caddy recreates it on start |
| lake | DuckLake Parquet data files (DuckLake clients on `development`) | Back up with the `postgres` volume, which holds the catalog; one without the other cannot be restored |

Startup initializes volume ownership. dbt creates its working file when needed.
`down` retains named volumes.

Scaffold smoke checks verify code loading, scaffold runs and the docs site, not
business serving. Deterministic DuckDB checks run in package containers.
Snowflake acceptance tests run only against explicitly selected, isolated
development schemas before shared activation. See
[ADR 0028](../../docs/adrs/0028-develop-locally-before-shared-snowflake-release.md).

## Settings each service reads

A deployment reads settings from three places:

- **`client.yaml`** in the client repository (`CLIENT_DIR`): the sources to
  run, their schedules, the warehouse, the reporting time zone and alerts.
  These settings are not secret. `ingestion` and `transformations` mount the
  file read-only at `/etc/analytics/client.yaml`
  (`ANALYTICS_CLIENT_CONFIG` names another path).
- **The env file** (`ANALYTICS_ENV_FILE`): passwords, API secrets and the host
  paths of secret files. It never enters Git or an image
  ([ADR 0032](../../docs/adrs/0032-read-secrets-from-environment-files.md)).
  The sample client's [`.env.example`](../../examples/sample-client/.env.example)
  lists every value.
- **Secret files** on the host, mounted read-only. Credential contents live
  only in these files, never in environment values.

### Set in your shell

| Setting | Default | Meaning |
| --- | --- | --- |
| `CLIENT_DIR` | `examples/sample-client` | The client repository: its `client.yaml` and dbt project |
| `ANALYTICS_ENV_FILE` | See [above](#docker-compose-deployment) | The env file to read |
| `ANALYTICS_PROJECT` | `analytics-<checkout folder>`; `analytics-ci` for `ci`; `analytics-<checkout folder>-development` for `development` | Compose project, volume and network name |

`scripts/platform` sets `ANALYTICS_ENVIRONMENT` to the target (`local`, `ci`
or `development`). On Linux it also sets `DOCKER_SOCKET_GID`. Do not set these yourself.
dbt's target follows from `ANALYTICS_ENVIRONMENT` and the `client.yaml`
`warehouse` (see `packages/transformations/README.md`).

### Set in the env file

| Setting | Required | Read by | Meaning |
| --- | --- | --- | --- |
| `DAGSTER_POSTGRES_PASSWORD` | Yes | `postgres`, Dagster services and their runs | Password of Dagster's run-history database |
| `COMPOSE_PROFILES` | No | Compose | `docs` starts the dbt documentation site |
| `DOCS_SITE_ADDRESS` | With `docs` | `docs` | Address Caddy serves, such as `http://:8080` |
| `DOCS_PASSWORD_HASH` | With `docs` | `docs` | Base64 bcrypt hash of the docs password; see [below](#dbt-documentation-site) |
| `SOURCE_SETTINGS_HOST_DIR` | To load sources; always on `development` | `ingestion` (local, development) | Host folder of source settings files, one per system; see [live local loads](#live-local-loads-adr-0029) |
| `SLACK_WEBHOOK_HOST_PATH` | With `alerts.slack` | `ingestion` (local, development) | Host file holding one Slack incoming-webhook URL |
| `CLIENT_REPO_HOST_DIR`, `CLIENT_REPO_DBT_FOLDER`, `CLIENT_REPO_PIPES_FOLDER` | No | `transformations`, `ingestion` (local, development) | The client's git repository, its dbt project's folder in it (default `transform`) and its pipes' folder (default `pipes`); see [the client repository](#the-client-repository-for-dbt-runs) |
| `DUCKLAKE_CATALOG_PASSWORD_HOST_PATH` | DuckLake on `development` | `postgres`, `ingestion`, `transformations` | Host file holding the DuckLake catalog role's password, one line |
| `DUCKLAKE_READER_PASSWORD_HOST_PATH` | DuckLake on `development` | `postgres` | Host file holding the password of `ducklake_reader`, the catalog's read-only login, one line |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE` | Snowflake on `development` | `ingestion`, `transformations` | The Snowflake identity loads and dbt builds sign in with, and the database they write |
| `SNOWFLAKE_PRIVATE_KEY_HOST_PATH` | Snowflake on `development` | `ingestion`, `transformations` | Host file holding that user's private key, mounted at `/run/secrets/snowflake_private_key` |
| `DAGSTER_PORT`, `DOCS_PORT` | No | Local and development targets | Host ports (defaults 3000 and 8080) |

### Inside each container

Run containers that Dagster starts for a code location receive that
service's environment and mounts ([one configuration path](#one-configuration-path-for-code-locations-and-runs)).

| Service | Environment | Mounts |
| --- | --- | --- |
| `permissions` | None | Every named volume, to give UID 10001 ownership once |
| `postgres` | `POSTGRES_PASSWORD` from `DAGSTER_POSTGRES_PASSWORD` | `postgres` volume. DuckLake adds the catalog and reader password files and `ducklake-catalog.sql` |
| `ingestion` | `ANALYTICS_ENVIRONMENT`, `DAGSTER_POSTGRES_PASSWORD`, `DAGSTER_CURRENT_IMAGE`. Local adds `SLACK_WEBHOOK_PATH` and `LOAD__WORKERS=1`; local and development add `ANALYTICS_CLIENT_REPO` and `ANALYTICS_CLIENT_PIPES_FOLDER` | `client.yaml`; `ingestion-state` and `artifacts` volumes. Local and development add the settings folder at `/run/secrets/sources`, the webhook file at `/run/secrets/slack_webhook` and the client repository at `/opt/client/repo`, read-only. DuckLake adds the `DUCKLAKE_*` settings, the catalog password file and the `lake` volume |
| `transformations` | As `ingestion`, without the local additions. Local adds `DBT_RAW_ROOT`; local and development add `ANALYTICS_CLIENT_REPO` and `ANALYTICS_CLIENT_DBT_FOLDER` | `client.yaml`; `artifacts`, `working` and `docs` volumes. Local adds `ingestion-state`, read-only. Local and development add the client repository at `/opt/client/repo`, read-only. DuckLake adds the same lake settings and mounts as `ingestion` |
| `webserver`, `daemon` | The shared Dagster values, and `ANALYTICS_NETWORK` | Docker socket; `artifacts` volume |
| `docs` | `DOCS_SITE_ADDRESS`, `DOCS_PASSWORD_HASH` | `Caddyfile`; `docs` volume, read-only; `docs-state` volume |

### Read with defaults

The packages read these settings too. The local and CI targets rely on the
defaults; a shared Snowflake deployment sets them in its own Compose override.

| Setting | Read by | Default | Meaning |
| --- | --- | --- | --- |
| `ANALYTICS_CLIENT_CONFIG` | `ingestion`, `transformations` | `/etc/analytics/client.yaml` | Path of `client.yaml` |
| `ANALYTICS_SOURCE_SECRETS_ROOT` | `ingestion` | `/run/secrets/sources` | Folder of source settings files |
| `ANALYTICS_INGESTION_STATE_ROOT` | `ingestion` | `/var/lib/analytics/ingestion` | Durable state of every source |
| `SHOPIFY_ORDERS_DATASET`, `SHOPIFY_CUSTOMERS_DATASET`, `SHOPIFY_PRODUCTS_DATASET`, `SHOPIFY_INVENTORY_DATASET`, `SHOPIFY_DISCOUNTS_DATASET`, `LOOP_RETURNS_DATASET` | `ingestion` | `*_RAW` names | Raw Snowflake schema of each source |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_PRIVATE_KEY_PATH` | `ingestion`, `transformations` | Set by `snowflake.yaml` | Snowflake identity; the key is a mounted file |
| `SNOWFLAKE_SCHEMA`, `DBT_STATEMENT_TIMEOUT_SECONDS` | `transformations` | See the [transformations guide](../../packages/transformations/README.md) | dbt's Snowflake target |
| `DUCKDB_PATH` | `transformations` | `/var/lib/analytics/working/warehouse.duckdb` | dbt's local warehouse file |
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | `ingestion`, `transformations` | Set by `ducklake.yaml` | DuckLake catalog connection and data folder; the password is a mounted file |

The toolkit sets the remaining values itself, such as
`ANALYTICS_REPORTING_TIME_ZONE` and `ANALYTICS_ENABLED_SOURCES`, which it
derives from `client.yaml`. The [ingestion](../../packages/ingestion/README.md)
and [transformations](../../packages/transformations/README.md) guides describe
each package's settings in full.

## Live local loads (ADR 0029)

The local stack can load real source data into each source's raw DuckDB file
in the ingestion-state volume, and local dbt reads those files
([ADR 0029](../../docs/adrs/0029-load-every-source-into-local-duckdb.md)).
Schedules start stopped. Launch each load by hand in the local Dagster UI, or
start a source's schedule there.

Every source reads its credentials and settings from one folder of JSON
files, one file per system: `shopify.json` (used by every Shopify source), `loop_returns.json`, `bigquery_<connection>.json` (one per BigQuery connection), `snowflake_<connection>.json` (one per Snowflake connection),
`google_sheets_<connection>.json` (one per Google Sheets connection), `impact_radius.json`, `klaviyo.json`, `roster.json`, `fairing.json`, `okendo.json`, `postscript.json`, `rivo.json`, `veracore_<connection>.json` (one per VeraCore system), `gorgias.json`, `northbeam.json`, `tiktok_ads.json`, `google_ads.json`, `ga4.json`, `google_search_console.json` and `meta_ads.json`. [Getting source credentials](../../packages/ingestion/docs/credentials/README.md)
lists each file's keys and how to get them.

Keep the folder outside the checkout, readable only by you. Put each file in
place yourself: write it by hand, or render it from your own password manager
outside the checkout. The repository holds no secret templates or secret-manager
commands ([ADR 0032](../../docs/adrs/0032-read-secrets-from-environment-files.md)).
Create the files with `umask 077`:

```sh
mkdir -p ~/.config/analytics-platform/local/sources && chmod 700 ~/.config/analytics-platform/local/sources
(umask 077; ${EDITOR:-vi} ~/.config/analytics-platform/local/sources/shopify.json)
```

Copy `.env.local.example` to the ignored `deploy/compose/.env.local` and add
the folder; the `local` target reads that file automatically. List the sources
to run under `sources` in the client's `client.yaml`
(`examples/sample-client/client.yaml` unless `CLIENT_DIR` names another
client), then start the stack:

```sh
SOURCE_SETTINGS_HOST_DIR=/Users/<you>/.config/analytics-platform/local/sources
```

```sh
./scripts/platform local up
```

The ingestion service and its run containers mount the settings folder at
`/run/secrets/sources`, read-only. An unset `SOURCE_SETTINGS_HOST_DIR` mounts
the empty `no-source-settings` folder, and each source's job fails before it
reads anything. A source registers its job only when `client.yaml` lists it;
a listed source without its settings file stops the ingestion code location
from loading. The `ci` target does not use `host.yaml`, so CI
never receives live credentials; its definitions load without settings
files, and every load refuses the `ci` target. The settings folder and its files
must be readable by the run containers' user (UID 10001) through Docker's file
sharing.

| Source | Settings file | Job | Raw file under the state volume |
| --- | --- | --- | --- |
| Shopify orders | `shopify.json` | `shopify_orders_load` | `shopify_orders/local/shopify_orders.duckdb` |
| Shopify customers | `shopify.json` | `shopify_customers_load` | `shopify_customers/local/shopify_customers.duckdb` |
| Shopify sessions | `shopify.json` | `shopify_sessions_load` | `shopify_sessions/local/shopify_sessions.duckdb` |
| Shopify landing pages | `shopify.json` | `shopify_landing_pages_load` | `shopify_landing_pages/local/shopify_landing_pages.duckdb` |
| Shopify sale costs | `shopify.json` | `shopify_costs_load` | `shopify_costs/local/shopify_costs.duckdb` |
| Shopify gift cards | `shopify.json` | `shopify_gift_cards_load` | `shopify_gift_cards/local/shopify_gift_cards.duckdb` |
| Shopify store credit summaries | `shopify.json` | `shopify_store_credit_summaries_load` | `shopify_store_credit_summaries/local/shopify_store_credit_summaries.duckdb` |
| Shopify store credit transactions | `shopify.json` | `shopify_store_credit_transactions_load` | `shopify_store_credit_transactions/local/shopify_store_credit_transactions.duckdb` |
| Shopify subscriptions | `shopify.json` | `shopify_subscriptions_load` | `shopify_subscriptions/local/shopify_subscriptions.duckdb` |
| Shopify inventory history | `shopify.json` | `shopify_inventory_history_load` | `shopify_inventory_history/local/shopify_inventory_history.duckdb` |
| Shopify products | `shopify.json` | `shopify_products_load` | `shopify_products/local/shopify_products.duckdb` |
| Shopify inventory | `shopify.json` | `shopify_inventory_load` | `shopify_inventory/local/shopify_inventory.duckdb` |
| Shopify discounts | `shopify.json` | `shopify_discounts_load` | `shopify_discounts/local/shopify_discounts.duckdb` |
| Loop Returns headers | `loop_returns.json` | `loop_returns_load` | `loop_returns/local/loop_returns.duckdb` |
| BigQuery connection `<name>`, such as GoodDay | `bigquery_<name>.json` | `bigquery_<name>_load` | `<name>/local/<name>.duckdb` |
| Snowflake connection `<name>`, such as a Heap share | `snowflake_<name>.json` | `snowflake_<name>_load` | `<name>/local/<name>.duckdb` |
| Google Sheets connection `<name>` | `google_sheets_<name>.json` | `google_sheets_<name>_load` | `<name>/local/<name>.duckdb` |
| Impact Radius actions | `impact_radius.json` | `impact_radius_load` | `impact_radius/local/impact_radius.duckdb` |
| TikTok Ads | `tiktok_ads.json` | `tiktok_ads_load` | `tiktok_ads/local/tiktok_ads.duckdb` |
| Google Ads | `google_ads.json` | `google_ads_load` | `google_ads/local/google_ads.duckdb` |
| Meta Ads | `meta_ads.json` | `meta_ads_load` | `meta_ads/local/meta_ads.duckdb` |
| Klaviyo | `klaviyo.json` | `klaviyo_load` | `klaviyo/local/klaviyo.duckdb` |
| Roster | `roster.json` | `roster_load` | `roster/local/roster.duckdb` |
| Fairing | `fairing.json` | `fairing_load` | `fairing/local/fairing.duckdb` |
| Northbeam | `northbeam.json` | `northbeam_load` | `northbeam/local/northbeam.duckdb` |
| Okendo reviews | `okendo.json` | `okendo_load` | `okendo/local/okendo.duckdb` |
| Postscript | `postscript.json` | `postscript_load` | `postscript/local/postscript.duckdb` |
| Rivo | `rivo.json` | `rivo_load` | `rivo/local/rivo.duckdb` |
| VeraCore connection `<name>`, one per system | `veracore_<name>.json` | `veracore_<name>_load` | `<name>/local/<name>.duckdb` |
| Gorgias | `gorgias.json` | `gorgias_load` | `gorgias/local/gorgias.duckdb` |
| GA4 reports | `ga4.json` | `ga4_load` | `ga4/local/ga4.duckdb` |
| Google Search Console | `google_search_console.json` | `google_search_console_load` | `google_search_console/local/google_search_console.duckdb` |

Adding another source needs no change to these Compose files: list it in
`client.yaml` and add its settings file.

Shopify orders are partitioned by the day of each order's last update;
launch a backfill of `raw/shopify_orders/orders` over the days to load. It
reads up to seven days per run.

Each run container has 2 GB of memory. Local ingestion sets `LOAD__WORKERS=1`,
so dlt loads one DuckDB insert job at a time; its parallel default runs out of
memory on a 12-hour window. DuckDB and DuckLake loads run one DuckDB thread per
CPU of the run container (DuckDB otherwise counts the host's), keep no
insertion order, and spill to `duckdb.tmp` in the source's ingestion state.
dlt's merge removes duplicate keys with a window query that cannot spill, so a
table with millions of wide rows in one window also declares its rows
deduplicated. A failed run leaves its load package, and the next run loads it
before reading its own window.

A BigQuery connection's `bigquery_<name>.json` holds its read-only
service-account key under `service_account`; `client.yaml` holds the project, dataset and tables, as the
[BigQuery guide](../../packages/ingestion/docs/sources/bigquery.md#bigquery-tables) describes.
Each table read is one billed BigQuery query with no per-query cost cap. dbt
builds the GoodDay inventory models when `client.yaml` lists the `goodday`
connection.

A Snowflake connection's `snowflake_<name>.json` holds its account, user,
role and private key; `client.yaml` holds the database, schema, warehouse and
tables, as the
[Snowflake guide](../../packages/ingestion/docs/sources/snowflake.md#snowflake-tables-and-shares)
describes. Each table read is one query on that warehouse.

A Google Sheets connection's `google_sheets_<name>.json` holds a
service-account credential under `service_account`; `client.yaml` lists the
connection's tabs to load, as the
[Google Sheets settings](../../packages/ingestion/docs/sources/google-sheets.md#settings)
describe. The job asks Google only for the read-only Sheets scope. Each run
replaces each tab's table with the tab as read. No dbt models read these
tables yet.

Impact Radius reads actions by action date, a day per partition from
`history_start`, for the program in `impact_radius.json`, and has no dbt
models yet.

TikTok Ads reads campaigns, ad groups, ads and the daily ad report for the
account in `tiktok_ads.json`, as the
[TikTok Ads section](../../packages/ingestion/docs/sources/tiktok-ads.md#tiktok-ads) describes.
It has no dbt models yet.

Google Ads reads the account, campaigns, ad groups, ads and five daily reports
for the account in `google_ads.json`, as the
[Google Ads section](../../packages/ingestion/docs/sources/google-ads.md#google-ads) describes.
It has no dbt models yet.

Meta Ads reads the ad account in `meta_ads.json`, as the
[Meta Ads section](../../packages/ingestion/docs/sources/meta-ads.md#meta-ads) describes.
Each table is a daily-partitioned asset from `history_start` in `client.yaml`;
load history with a Dagster backfill of the days you want.

Klaviyo reads with the read-only private key in `klaviyo.json`, as the
[Klaviyo section](../../packages/ingestion/docs/sources/klaviyo.md#klaviyo) describes:
one asset per table, `raw/klaviyo/<table>`. Events, profiles and flow
performance are partitioned by day from `history_start` in `client.yaml`;
backfill partitions to load history. Definitions, membership and campaign
performance are snapshots, read in full whenever a run includes them.

Roster loads attributions, referral rewards, clicks and contacts with the API
token in `roster.json`, as the
[Roster section](../../packages/ingestion/docs/sources/roster.md#roster) describes. Its
first run reads the last three days; load earlier history by starting
`roster_load` with a `start` day.

VeraCore loads warehouse orders, packages, fully canceled orders, offers and
stock by warehouse for each VeraCore system, a connection, with the web
service user in its `veracore_<name>.json`, as the
[VeraCore section](../../packages/ingestion/docs/sources/veracore.md#veracore) describes:
one asset per table, `raw/veracore/<name>/<table>`. Warehouse orders, packages and
cancellations are partitioned by day from `history_start`; backfill
partitions to load history. Offers and stock are snapshots.

GA4 loads one asset per table, `raw/ga4/<table>`, for the property in
`ga4.json`: daily reports partitioned by day from `history_start`, and the
property's catalog. It has no dbt models yet. List `ga4` with its
`history_start` in `client.yaml`, as the
[GA4 section](../../packages/ingestion/docs/sources/ga4.md#ga4-reports) describes.

After the loads, build every enabled model from the checkout with
`./scripts/platform local dbt build`.
Local `dbt` commands write the `local_*` schemas unless `DBT_NAMESPACE` is set;
the `ci` target and Snowflake targets require an explicit namespace.

To look at the data, run
`./scripts/platform local browse`.
It needs the DuckDB CLI on the host (`brew install duckdb`). It copies the
warehouse and each raw file into a private temporary folder, opens them
read-only in the DuckDB UI at <http://localhost:4213>, and deletes the copies
when you type `.exit`. Raw files are attached under the aliases dbt uses, such
as `raw_shopify_orders`, so staging views resolve. Raw files
hold private customer data. Keep them in the volume, and remove them when you
no longer need them: `./scripts/platform local down --volumes` deletes every
local volume, including these files and Dagster's run history.

## The client repository for dbt runs

By default a dbt job reads the client's dbt project that the client's
transformations image holds, so a change reaches Dagster only with a new image.
Set `CLIENT_REPO_HOST_DIR` to the client's git repository on the host, and
`CLIENT_REPO_DBT_FOLDER` to its dbt project's folder when that is not `transform`.
The transformations service and its runs then mount the repository read-only
at `/opt/client/repo`. By default, `dbt_build` reads the project from the
commit `HEAD` names when the run starts. With an explicit `ref`, it reads both
the project and `client.yaml` from that commit. Uncommitted changes are never read
([transformations guide](../../packages/transformations/README.md#where-a-run-reads-the-project)).
The repository must be readable by the run containers' user (UID 10001).
Unset, the folder `no-client-repo` is mounted and nothing changes.

The ingestion service mounts the same repository for the client's own pipes
([ADR 0049](../../docs/adrs/0049-run-a-clients-own-pipes-from-its-repository.md)):
with it set, `source_check` registers and reads `pipes/<name>.yaml` from the
commit or branch a run names (`CLIENT_REPO_PIPES_FOLDER` names another
folder), and each pipe that `client.yaml` lists under `pipes` loads from the
repository's latest commit. Listing a pipe without the repository stops the
ingestion definitions loading. See the [ingestion guide](../../packages/ingestion/docs/pipes.md#a-clients-own-pipes).

## dbt documentation site

The `docs` Compose service runs Caddy, a web server, from `Caddyfile`. It starts
only where `COMPOSE_PROFILES` includes `docs`, as in the local and CI example
file. It serves the dbt documentation and column lineage at
`http://localhost:8080` behind a shared login, with the fixture password in
`.env.local.example`. `local smoke` checks that login with the fixture password,
so keep the example's `DOCS_PASSWORD_HASH` in a local env file you smoke-test.
Caddy serves the `docs` volume read-only and proxies
nothing, so Dagster stays on loopback. Its content security policy
allows only the pages' inline code and blocks every network connection, which
also blocks the usage tracking bundled in both pages.
The [transformations `dbt_docs` job](../../packages/transformations/README.md#dbt-documentation-site)
writes both pages. `DOCS_PASSWORD_HASH` is a base64-encoded bcrypt hash; an
empty hash stops Caddy from loading, so the site never runs without a password.
Generate one with the `docs` service's own Caddy image:

```sh
./scripts/platform local compose run --rm --no-deps -T docs \
  caddy hash-password --plaintext '<password>' | tr -d '\n' | base64
```

`ci smoke` builds the docs and checks the login.

## Development target

`development` runs the whole stack on this machine against the client's real
warehouse and real source credentials. Its stack is separate from the
checkout's local one. The dispatcher reads `warehouse` from the client's
`client.yaml` and adds that warehouse's overlay, `ducklake.yaml` or
`snowflake.yaml`.

`snowflake.yaml` gives `ingestion`, `transformations` and their runs the
client's Snowflake identity from the env file: `SNOWFLAKE_ACCOUNT`,
`SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_DATABASE` and
`SNOWFLAKE_WAREHOUSE`. It mounts the private key file that
`SNOWFLAKE_PRIVATE_KEY_HOST_PATH` names, read-only. Loads and dbt builds share
that one identity, so its role must be able to create schemas in the
database. The database itself, the role and the warehouse are created outside
the toolkit. Shopify orders history, a refresh and the dbt build after them
have run this way against a real Snowflake database; the acceptance tests of
[ADR 0028](../../docs/adrs/0028-develop-locally-before-shared-snowflake-release.md)
have not.

`ducklake.yaml` keeps the whole lake inside the stack:

- The catalog is a `ducklake` database, owned by a `ducklake` login role, in the
  stack's Postgres. `ducklake-catalog.sql` creates both the first time Postgres
  starts on an empty volume, with the password from
  `DUCKLAKE_CATALOG_PASSWORD_HOST_PATH`.
- `ducklake_reader` is a login that can only read the catalog, with the
  password from `DUCKLAKE_READER_PASSWORD_HOST_PATH`. It gets `SELECT` on every
  table the `ducklake` role creates in the `lake` schema, including the ones
  DuckLake adds as the lake grows. A reader outside the stack, such as Cube in
  Dipper's stack, signs in with it: it joins the `<project>_network` network,
  reaches Postgres at `postgres:5432`, mounts the `<project>_lake` volume
  read-only, and attaches the lake read-only with metadata schema `lake`.
  `<project>` is the stack's name, such as `analytics-pipelines-development`.
- The Parquet data files live in the `lake` volume, at the same path in
  `ingestion`, `transformations` and their runs, because the catalog records it.
- The images install DuckDB's `ducklake` and `postgres` extensions at build
  time, so runs never download them. `smoke` checks that they load.

```sh
cp deploy/compose/.env.development.example deploy/compose/.env.development
# Fill it in, then:
./scripts/platform development up
DBT_NAMESPACE=dev ./scripts/platform development dbt build
./scripts/platform development down       # keeps the lake
./scripts/platform development down -v    # deletes the lake, its catalog and run history
```

The lake holds real source data, including personal data such as order contact
details. It stays in this machine's Docker volumes until `down -v` removes
them. If `ducklake-catalog.sql` fails, Postgres still starts on the next try,
without the catalog; remove the volumes and start again. Changing either
password works the same way. `smoke` does not run on `development` yet.

## Shared environments

This repository ships the `local`, `ci` and `development` targets. To run the platform on
a shared host against Snowflake, write your own Compose override for that host.
Give it separate identities, databases, schemas, metadata passwords and API
secrets, and mount credential files read-only for UID 10001. Follow
[ADR 0028](../../docs/adrs/0028-develop-locally-before-shared-snowflake-release.md):
validate changes locally first, then run the opt-in Snowflake acceptance tests
in each package before a shared release.
