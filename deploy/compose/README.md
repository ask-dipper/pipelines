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
probes, and `development.yaml` requires the settings folder and the client repository.

The `local` target reads the ignored `deploy/compose/.env.local` when it exists
and otherwise the fixture-only `.env.local.example`; the `ci` target always uses
the example. The `development` target reads the ignored
`deploy/compose/.env.development` and stops if it is missing. Set
`ANALYTICS_ENV_FILE` to choose another file for `local` or `development`.
CI rejects overrides pointing anywhere except its checked-in fixture.

### Keep the environment file private

Before upgrading, check the owner and permissions of each environment file.
Only the two checked-in examples are public. Run `scripts/platform` as the
owner of a regular file with mode `0600`, or `0400` for read-only use.
Use a trusted directory on encrypted storage. Avoid symbolic links and
hard links. The dispatcher checks metadata before starting or stopping a
service and leaves the original file unchanged on failure.

Create a new file with `umask 077`. For an existing file, verify ownership
and that the file has no links before running `chmod 600` on it. If others
could have read it, review access and rotate affected credentials. Point
`ANALYTICS_ENV_FILE` at the private file directly. Use a separate file per
target.

### Name the stack

Each checkout gets its own local stack, named `analytics-<checkout folder>`
(for example `analytics-pipelines`), so worktrees do not share volumes or a
network. When this tree is a folder of a larger repository, the checkout folder
is that repository's. Set `ANALYTICS_PROJECT` to choose another name, and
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
Use `config --quiet` for checks. For a preview, `config` masks password,
password hash, token, secret, API key and private key fields, including
copies under YAML extension fields. It refuses `--environment` and
`--variables`, which could dump interpolation inputs. A setup error reports
a configuration failure without repeating lines from the environment file.
Verify file syntax and required settings privately.

A preview still contains host paths, mount targets, connection settings and
other operational details. Keep it private. Do not use it as a deployment
file. Use `scripts/platform` directly for service operations so that the
services receive their original settings.

## Run concurrency

Dagster runs one run that opens the warehouse at a time on a DuckDB target,
which protects its shared DuckDB file, and four on DuckLake, MotherDuck and
Snowflake targets, where loads of different sources, a build and a check of a draft run
together. On every target a rules check of a draft (`dbt_rules`), which opens
no warehouse, runs beside them. `DAGSTER_HOME` picks the instance file that
sets these numbers: `compose.yaml` gives `instances/duckdb`, and
`ducklake.yaml`, `motherduck.yaml` and `snowflake.yaml` give
`instances/concurrent-writers`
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
or less; ingestion and transformations run their tests on four workers. Lanes
start in order (ingestion, transformations, client-config, the sample client),
each as soon as a place frees. Every package's status is
collected, so one failure cannot hide another. Output is grouped by package,
in the order packages finish.
Focused checks still run only the selected package. On a developer machine
`check` and `verify` wait in a queue (`scripts/queue.sh`), so one runs at a time
across every checkout and Dipper's checks, and a queued command stops after 30
minutes. The two test packages share Docker's CPUs: on four or fewer, each runs
two workers. Transformation tests use
one process so shared dbt builds and parsed manifests are reused across the suite.

Checks yield to a machine's real work, such as a client's loads and dbt
builds on a shared host:

- Check containers take Docker's lowest CPU share, so they get only the CPU
  that other containers leave; on an idle machine they run at full speed.
  `HEAVY_CHECKS_CPUS=2` also caps each check container at two CPUs.
- A queued command runs at low priority on the host: `nice`, `ionice` on Linux
  and `taskpolicy` on macOS.
- Holding its place in the queue, a check or verify first waits while any
  stack on the machine runs a Dagster run container (label
  `analytics/project`) or a one-off `ingestion` or `transformations`
  container, such as `platform development dbt`
  (`scripts/active_runs.py`). It waits up to `HEAVY_CHECKS_YIELD_SECONDS`
  (600 by default; the wait does not count toward the 30 minutes), then starts
  anyway. While such work runs, lanes run one at a time.
- `HEAVY_CHECKS_FULL_SPEED=1` skips the wait and runs everything at normal
  priority.

The integration stack that `ci verify` starts, the sample client's own check
container, and image builds, which Docker's builder runs, run at normal
priority. Only a dependency or Dockerfile change makes a long build.

GitHub runs these checks on a GitHub or Blacksmith runner ([CI checks](#ci-checks)).
`./scripts/platform ci check --base origin/main`
asks the change router (`scripts/ci_docs.py`) which checks the working tree
needs compared with that commit, including uncommitted and untracked files.
It checks links in the changed documentation, fails a change to
`contract.json` that leaves `CHANGELOG.md` untouched, fails a change to
`VERSION` or the sample client's `toolkit.env` that is not a tagged release
commit ([ADR 0082](../../docs/adrs/0082-release-every-passing-push-to-main.md)),
and runs only the selected
package checks. When the router also selects integration, it says to run
`./scripts/platform ci verify --base origin/main`. This keeps package selection
and adds the complete integration checks. Naming a package still runs that
package, using the router's dbt selection:

| Changed paths | Required lanes |
| --- | --- |
| Recognized documentation only, including `CHANGELOG.md`, `ROADMAP.md`, `GLOSSARY.md` and Markdown under `.agents/` | Documentation and script validation |
| `size-limits.json` or `suppressions.json` only | The repository checks that run before any package |
| `packages/NAME/tests/` only | Selected package checks |
| Other files under `packages/NAME/` | Selected package checks plus integration |
| A release commit's `VERSION` and sample pin, which ran every check before it was made | Nothing more |
| The rehearsal's files, `deploy/compose/` or the upgrade code | The above plus the upgrade rehearsal |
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
test and check every Markdown link. This full check runs only in CI, where `CI`
is set: manual GitHub runs use it, one lane per job, and so does a push to
`main` with no earlier passing push in its history. On a developer machine `ci check` and
`ci verify` refuse to run without `--base`; `local check` compares with the
commit the checkout shares with `main`, and an unchanged checkout runs no
package. With a base, there or in CI (a push to
`main` compares with the last push that passed), a change that selects every
dbt test runs the changed dbt tests instead, so a range that also touches
tooling still tests the models and macros it changes. Every dbt test runs in a
full check: a manual GitHub run with scope `all`, or `dbt_tests: all`.

Mixed changes take the union of required lanes; renames consider both paths.

Dagster code-location and daemon checks run every 60 seconds after each check
finishes, with three consecutive failures marking a service unhealthy. These
CLI checks load Python packages and can consume a full CPU thread for several
seconds even on an idle stack. Readiness and liveness tests, timeouts, and
startup grace periods are unchanged. Failure detection takes roughly three to
four minutes, including check time and timeouts.

On a fresh Postgres volume the first code server initializes Dagster's run
storage. Compose waits for the transformations server to become healthy before
starting ingestion so the two cannot create the same tables concurrently.
A standalone `dbt` command still needs no ingestion service or source keys.
Starting just the ingestion service through Compose also starts transformations.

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

### Build and check release images

Build the pinned tag with `umask 022` so files copied into the images stay
readable by the non-root users the containers run as. To keep build logs
private, set the log file's permissions separately, not the build's umask.

```sh
version=5.1.0  # Use the client's target version.
(umask 022; ./scripts/platform local release "v$version") &&
  docker run --rm --network none --entrypoint sh "analytics-control-plane:$version" \
    -ec 'test -r /opt/dagster/workspace.yaml'
```

Run the workspace check as the image's default user, not as root. The
client's offline model check does not start Dagster and cannot catch this
failure. Before upgrading, also check that the exact release images start
and that both Dagster code locations load in an isolated stack. Keep the
previous release images available for rollback where the upgrade notes allow it.

### Upgrading PostgreSQL 16

The metadata server, DuckLake catalog and bundled dump and restore tools
use PostgreSQL 16.16. Before upgrading, pause schedules, drain active runs
and take a verified backup of the metadata and any catalog together with
its lake files. Review [16.15](https://www.postgresql.org/docs/release/16.15/)
and [16.16](https://www.postgresql.org/docs/release/16.16/) for applicable
replication, extension, restore and reindexing steps.

Keep the existing PostgreSQL 16 volume. Rebuild the pinned images, recreate
the services, and verify run history and a read from each catalog before
resuming schedules. Test recovery in a separate project.

## CI checks

`.github/workflows/check.yml` runs on GitHub's hosted `ubuntu-24.04` runner,
which is free for a public repository. A manual run can choose Blacksmith's
4-core ARM runner, `blacksmith-4vcpu-ubuntu-2404-arm`, with its `runner`
input, for when GitHub's runners are unavailable; Blacksmith bills its own
minutes. Both use the same Ubuntu image with Docker; each job installs
Compose 5 for the machine's architecture (`.github/actions/setup-stack`).

The `route` job scans the full history for secrets with gitleaks, using
`.gitleaks.toml`, and chooses the lanes. Each lane is a `gate` job on a
machine of its own, side by side: a package (`ci check <package>`), the stack
(`ci verify --stack-only`: the configuration checks, `ci up` and
`ci smoke`), or the upgrade rehearsal (`ci upgrade`). Only a push to `main`
starts the workflow; a pushed branch or a pull request does not, to save
runner minutes, so a change is checked on `main` after it merges, and a local
check before that is optional. A push to `main` compares with the last
push that passed on `main`, so the next run also checks the changes of a
cancelled or failed run, and runs the lanes the change router selects with
`--base`. Integration does not rerun unrelated package checks. A run started
by hand, on any branch (`gh workflow run check.yml --ref BRANCH`), runs every
lane and every dbt test, unless its `scope` input is `changed`. Each run uses
its own Compose project per lane, so cleanup removes its volumes.

Pipelines has two channels
([ADR 0083](../../docs/adrs/0083-ship-nightly-on-each-push-and-stable-each-night.md)).
Once a push's lanes pass, the `nightly` job moves the `nightly` tag and the
"Pipelines nightly" prerelease to that commit, only ever forward. A newer
push cancels an older push's run. Each night, and on a run started by hand on
`main`, a `CHANGELOG.md` with entries under `## Unreleased` makes a stable
release ([ADR 0082](../../docs/adrs/0082-release-every-passing-push-to-main.md)):
the route refuses a change to `VERSION` or the sample pin since the last
release that the release job did not make, every lane runs, and once all
pass, the `release` job runs `scripts/release.py`, commits
"Release v<version>" to `main`, tags it and publishes a GitHub release. When
`main` moved on during the checks, it releases nothing, and the next stable
run releases. A stable run is never cancelled, so a release is never cut off
halfway. A night without entries runs only the upgrade rehearsal, unless
`main` has had no commit for a day. To retry a failed `release` or `nightly`
job alone, re-run the run's failed jobs.

Running the same checks locally is optional, for faster feedback while
iterating. For package changes, start with
`./scripts/platform local check`, which runs the checks the
change needs, or name a package: `./scripts/platform local check ingestion`
(or `transformations` / `client-config` / `sample-client`).
For container, dependency, deployment, or orchestration changes, add the
integration checks from the repository root:

```sh
./scripts/platform ci verify --base main
```

ShellCheck must be installed on the host.

After the package checks, `ci verify` runs the upgrade rehearsal
([ADR 0075](../../docs/adrs/0075-rehearse-raw-upgrades.md)) when it has no
base, or when the change touches what the rehearsal runs or the upgrade code
(`UPGRADE_PATHS` in `scripts/ci_docs.py`). Other changes leave it to CI's
nightly run on `main`. It also runs by itself:

```sh
./scripts/platform local upgrade              # from the last release
./scripts/platform local upgrade --from REV   # from another commit
```

On a release's own commit, the first command starts from the release before
it. The rehearsal starts a stack on the previous release's images, building
them from that release's commit if they don't exist, and loads made-up
Shopify orders from a fixture on the stack's network into a local DuckLake.
Then it restarts the same volumes on images built from the checkout as it is.
Both the upgrade and storage rehearsals build the client image from the
pinned toolkit first. Compose reuses that image during the snapshot so build logs cannot enter
the JSON used to compare the rows. The upgrade rehearsal passes when
`raw_upgrade` finishes without help, every raw table loaded before the
upgrade is under the source's current raw schema with the same columns and
values, a load and a dbt build succeed, and no run failed. Each run uses its own Compose project, `<project>-upgrade-<pid>`, and removes
the project's containers, volumes and candidate images on exit. It takes about
five minutes once the images exist.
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
| working | Local DuckDB database or the shared [DuckLake read cache](#ducklake-read-cache) | Rebuild the database from source checkpoints and transformations. Never back up or restore the cache. |
| docs | dbt documentation page for the docs site | Rerun the `dbt_docs` job |
| docs-state | Caddy's state | Caddy recreates it on start |
| lake | DuckLake Parquet data files in directory mode | Back up with the `postgres` volume, which holds the catalog. For bucket mode, back up the catalog and all referenced bucket objects together |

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
| `SOURCE_SETTINGS_HOST_DIR` | To load sources; always on `development` | `ingestion` (local, development) | Host folder of source and named-connection settings files; see [live local loads](#live-local-loads-adr-0029) |
| `SOURCE_SETTINGS_KEY_HOST_PATH` | With encrypted source settings | `ingestion` and its runs (local, development) | Absolute path to a separate workspace private key, mounted read-only. See [prepare or rotate an encrypted directory](../../docs/encrypted-source-settings.md) |
| `SLACK_WEBHOOK_HOST_PATH` | With `alerts.slack` | `ingestion` (local, development) | Host file holding one Slack incoming-webhook URL |
| `CLIENT_REPO_HOST_DIR` | Always on `development`; optional on `local` | `transformations`, `ingestion` (local, development) | Absolute host path of the client's git repository; see [the client repository](#the-client-repository-for-dbt-runs) |
| `CLIENT_REPO_DBT_FOLDER`, `CLIENT_REPO_PIPES_FOLDER` | No | `transformations`, `ingestion` (local, development) | The dbt project's folder (default `transform`) and the pipes' folder (default `pipes`) inside the client's git repository; see [the client repository](#the-client-repository-for-dbt-runs) |
| `DUCKLAKE_CATALOG_PASSWORD_HOST_PATH` | DuckLake on `development` | `postgres`, `ingestion`, `transformations` | Host file holding the DuckLake catalog role's password, one line |
| `DUCKLAKE_READER_PASSWORD_HOST_PATH` | DuckLake on `development` | `postgres` | Host file holding the password of `ducklake_reader`, the catalog's read-only login, one line |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE` | Snowflake on `development` | `ingestion`, `transformations` | The Snowflake identity loads and dbt builds sign in with, and the database they write |
| `SNOWFLAKE_PRIVATE_KEY_HOST_PATH` | Snowflake on `development` | `ingestion`, `transformations` | Host file holding that user's private key, mounted at `/run/secrets/snowflake_private_key` |
| `MOTHERDUCK_DATABASE` | MotherDuck on `development` | `ingestion`, `transformations` | The DuckLake database on MotherDuck that loads and dbt builds write |
| `MOTHERDUCK_TOKEN_HOST_PATH` | MotherDuck on `development` | `ingestion`, `transformations` | Host file holding the MotherDuck access token, one line, mounted at `/run/secrets/motherduck_token` |
| `DAGSTER_PORT`, `DOCS_PORT` | No | Local and development targets | Host ports (defaults 3000 and 8080) |

### Inside each container

Run containers that Dagster starts for a code location receive that
service's environment and mounts ([one configuration path](#one-configuration-path-for-code-locations-and-runs)).

| Service | Environment | Mounts |
| --- | --- | --- |
| `permissions` | None | Every named volume, to give UID 10001 ownership once |
| `postgres` | `POSTGRES_PASSWORD` from `DAGSTER_POSTGRES_PASSWORD` | `postgres` volume. DuckLake adds the catalog and reader password files and `ducklake-catalog.sql` |
| `ingestion` | `ANALYTICS_ENVIRONMENT`, `DAGSTER_POSTGRES_PASSWORD`, `ANALYTICS_MIGRATION_STATUS_FILE`, `DAGSTER_CURRENT_IMAGE`. Local adds `SLACK_WEBHOOK_PATH` and `LOAD__WORKERS=1`; local and development add `ANALYTICS_CLIENT_REPO` and `ANALYTICS_CLIENT_PIPES_FOLDER` | `client.yaml`; `ingestion-state` and `artifacts` volumes. Local also mounts `working` so `source_drop` can remove staging. Local and development add the optional source decryption key at `/run/secrets/source-settings-key`, the settings folder at `/run/secrets/sources`, the webhook file at `/run/secrets/slack_webhook` and the client repository at `/opt/client/repo`, read-only. DuckLake adds `LOAD__WORKERS=1`, the `DUCKLAKE_*` settings, the catalog password file and the `lake` and `working` volumes |
| `transformations` | As `ingestion`, without the local additions. Local adds `DBT_RAW_ROOT`; local and development add `ANALYTICS_CLIENT_REPO`, `ANALYTICS_CLIENT_DBT_FOLDER` and `ANALYTICS_CLIENT_PIPES_FOLDER` | `client.yaml`; `artifacts`, `working` and `docs` volumes. Local adds `ingestion-state`, read-only. Local and development add the client repository at `/opt/client/repo`, read-only. DuckLake adds the same lake settings and mounts as `ingestion` |
| `webserver`, `daemon` | The shared Dagster values, and `ANALYTICS_NETWORK` | Docker socket; `artifacts` volume |
| `docs` | `DOCS_SITE_ADDRESS`, `DOCS_PASSWORD_HASH` | `Caddyfile`; `docs` volume, read-only; `docs-state` volume |

### Read with defaults

The packages read these settings too. The local and CI targets rely on the
defaults; a shared Snowflake deployment sets them in its own Compose override.

| Setting | Read by | Default | Meaning |
| --- | --- | --- | --- |
| `ANALYTICS_CLIENT_CONFIG` | `ingestion`, `transformations` | `/etc/analytics/client.yaml` | Path of `client.yaml` |
| `ANALYTICS_DAGSTER_URL` | `ingestion` | `http://webserver:3000` | Internal Dagster address for a source drop's read-only dbt ownership check |
| `ANALYTICS_SOURCE_SECRETS_ROOT` | `ingestion` | `/run/secrets/sources` | Folder of source settings files |
| `ANALYTICS_SOURCE_KEY_PATH` | `ingestion` | Empty, or `/run/secrets/source-settings-key` for encrypted settings | Private key file for the source directory |
| `ANALYTICS_INGESTION_STATE_ROOT` | `ingestion` | `/var/lib/analytics/ingestion` | Durable state of every source |
| `ANALYTICS_MIGRATION_STATUS_FILE` | `ingestion`, `transformations` | `/var/lib/analytics/artifacts/raw-migrations-pending.json` | Payload-free list of enabled sources blocked by pending legacy load packages |
| `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_PRIVATE_KEY_PATH` | `ingestion`, `transformations` | Set by `snowflake.yaml` | Snowflake identity; the key is a mounted file |
| `MOTHERDUCK_DATABASE`, `MOTHERDUCK_TOKEN_PATH` | `ingestion`, `transformations` | Set by `motherduck.yaml` | MotherDuck database; the token is a mounted file |
| `SNOWFLAKE_SCHEMA`, `DBT_STATEMENT_TIMEOUT_SECONDS` | `transformations` | See the [transformations guide](../../packages/transformations/README.md) | dbt's Snowflake target |
| `ANALYTICS_DBT_STATE_PATH` | `transformations` | `/var/lib/analytics/artifacts/dbt-state` | Each namespace's last successful dbt build, which later builds and checks compare with ([ADR 0079](../../docs/adrs/0079-build-only-what-changed-since-the-last-build.md)) |
| `DUCKDB_PATH` | `transformations` and local `ingestion` | `/var/lib/analytics/working/warehouse.duckdb` | dbt's local warehouse file; set the same path for both services |
| `DUCKLAKE_S3_SETTINGS_HOST_PATH` | `ingestion`, `transformations`, launched runs | Required for an S3 root | Absolute host path of the prefix-scoped writer JSON. See [ADR 0084](../../docs/adrs/0084-store-ducklake-data-in-a-bucket.md) |
| `DUCKLAKE_CATALOG_HOST`, `DUCKLAKE_CATALOG_PORT`, `DUCKLAKE_CATALOG_DATABASE`, `DUCKLAKE_CATALOG_USER`, `DUCKLAKE_CATALOG_PASSWORD_PATH`, `DUCKLAKE_DATA_PATH` | `ingestion`, `transformations` | Set by `ducklake.yaml` | DuckLake catalog connection and absolute data folder or S3 prefix; the password is a mounted file |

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

All source settings files mount from the same host folder. See
[Getting source credentials](../../packages/ingestion/docs/credentials/README.md)
for file names, including those scoped to a connection, and required keys.

Keep the folder outside the checkout and private to the credential owner and
Pipelines’ ingestion process. Put each file in place yourself: write it by hand,
or render it from your own password manager outside the checkout. The repository
holds no secret templates or secret-manager commands
([ADR 0032](../../docs/adrs/0032-read-secrets-from-environment-files.md)).
Start by creating the files with `umask 077`:

```sh
mkdir -p ~/.config/analytics-platform/local/sources && chmod 700 ~/.config/analytics-platform/local/sources
(umask 077; ${EDITOR:-vi} ~/.config/analytics-platform/local/sources/shopify.json)
```

On a Linux Docker host where ingestion and the credential owner run as different
users, assign the folder and each settings file to the dedicated ingestion group
(usually host GID `10001`; use the mapped GID if Docker remaps users). Set the
folder to `2750` and the settings files to `0640`. The folder’s leading `2` makes
new files inherit its group; it does not grant group read access by itself.
Use `test -r` inside the ingestion container to verify the mounted file is readable
without opening it. Do not grant access to other users or mount the folder writable.

With `umask 077`, copy `.env.local.example` to the ignored
`deploy/compose/.env.local` and add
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

For settings managed by a form, first [prepare the encrypted folder](../../docs/encrypted-source-settings.md).
Set `SOURCE_SETTINGS_KEY_HOST_PATH` to the separate private key path. The
example above also supports JSON supplied directly by an operator.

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

The [source guides](../../packages/ingestion/README.md#source-guides) name
each load job and dataset. On local DuckDB, look for
`<source>/local/<source>.duckdb` under the state volume; a named connection
uses `<source>_<connection>` in place of `<source>`.

Adding another source needs no change to these Compose files: list it in
`client.yaml` and add its settings file.

Shopify orders are partitioned by the day of each order's last update;
launch a backfill of `raw/shopify_orders/orders` over the days to load. It
reads up to seven days per run.

Docker removes each run container when it exits (`auto_remove` in
[`deploy/dagster/instance.yaml`](../dagster/instance.yaml)). The run's status
and event log stay in Postgres and its stdout and stderr in the `artifacts`
volume, so the Dagster UI still shows every finished, failed or canceled run.
Releases before this kept stopped run containers; remove them with
`docker container prune --filter label=analytics/project=<project>`, which
leaves running containers, services and volumes alone.

Each run container has 2 GB of memory. Local and DuckLake ingestion set
`LOAD__WORKERS=1`, so dlt loads one job at a time; its default of 20 parallel
jobs runs out of memory. On DuckDB that happens on a 12-hour window. On
DuckLake, each job's connection attaches the lake and holds its catalog, some
200 MB per connection on a lake with a few months of hourly loads. DuckDB and DuckLake loads run one DuckDB thread per
CPU of the run container (DuckDB otherwise counts the host's), keep no
insertion order, and spill to `duckdb.tmp` in the source's ingestion state.
dlt's merge removes duplicate keys with a window query that cannot spill, so a
table with millions of wide rows in one window also declares its rows
deduplicated. A failed run leaves its load package, and the next run loads it
before reading its own window.

For history loads, source-specific settings, and staging coverage, use the
[source guides](../../packages/ingestion/README.md#source-guides).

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
Leaving `CLIENT_REPO_HOST_DIR` unset mounts `no-client-repo` on `local`, while
`development` requires `CLIENT_REPO_HOST_DIR`.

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
`client.yaml` and adds that warehouse's overlay, `ducklake.yaml`,
`motherduck.yaml` or `snowflake.yaml`.

`motherduck.yaml` gives `ingestion`, `transformations` and their runs
`MOTHERDUCK_DATABASE` from the env file and mounts the token file that
`MOTHERDUCK_TOKEN_HOST_PATH` names, read-only
([ADR 0096](../../docs/adrs/0096-add-motherduck-as-a-serving-warehouse.md)).
Loads and dbt builds share that one token. Create the database outside the
toolkit first, as a DuckLake on MotherDuck's storage:
`CREATE DATABASE <name> (TYPE DUCKLAKE)`. The lake's own jobs (backup,
relocation, compaction and maintenance) are not defined on a MotherDuck
client, and a history trim is refused there. A live check on 2026-12-19 ran
synthetic dlt loads and dbt builds together against a real MotherDuck
database through the toolkit's target and profile; no real source and no
Compose stack has run this way yet
([ADR 0096](../../docs/adrs/0096-add-motherduck-as-a-serving-warehouse.md)).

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

`ducklake.yaml` configures a local Postgres catalog and the selected data location.

- The catalog is a `ducklake` database, owned by a `ducklake` login role, in the
  stack's Postgres. `ducklake-catalog.sql` creates both the first time Postgres
  starts on an empty volume, with the password from
  `DUCKLAKE_CATALOG_PASSWORD_HOST_PATH`.
- `ducklake_reader` is a login that can only read the catalog, with the
  password from `DUCKLAKE_READER_PASSWORD_HOST_PATH`. It gets `SELECT` on every
  table the `ducklake` role creates in the `lake` schema, including the ones
  DuckLake adds as the lake grows. A reader outside the stack, such as Cube in
  Dipper's stack, signs in with it: it joins the `<project>_network` network,
  reaches Postgres at `postgres:5432`, attaches the lake read-only with metadata schema `lake`, and reads
  data from the read-only `<project>_lake` volume or from the same bucket
  prefix using its own read-only object-store identity.
  `<project>` is the stack's name, such as `analytics-pipelines-development`.
- By default, Parquet data lives in the `lake` volume, at the same path in
  `ingestion`, `transformations` and their runs, because the catalog records it. For a new bucket-backed lake, set
  `DUCKLAKE_DATA_PATH=s3://bucket/client/prefix/` and mount its writer file.
- The images install DuckDB's `ducklake`, `postgres` and `httpfs` extensions at build
  time, so runs never download them. Ingestion and transformations also
  install the signed community extension `cache_httpfs` 0.14.3. The build checks
  the SHA-256 of its Linux amd64 or arm64 binary. DuckDB's community
  repository has no historical version selector, so review both hashes when
  upgrading DuckDB or the extension. `smoke` checks that they load.

### DuckLake read cache

With a bucket, ingestion and dbt share immutable DuckLake Parquet blocks under
`/var/lib/analytics/working/ducklake-cache` on the stack's `working` volume.
That folder contains **client data**. Do not share it between stacks or
back it up. The catalog and bucket, not the cache, determine which files
and deletes a query sees. Writes go to the bucket. A missing or unwritable
cache leaves both services reading the bucket directly. Directory lakes
do not use this cache.

The cache targets 8 GiB total across both services and all identities.
It reserves at least 5% of the filesystem for other uses. These are free-space
thresholds, not a filesystem quota. Connections remove blocks not touched
for a day. At capacity they also remove the oldest blocks until 10% of the
budget is available again. With no runs, blocks stay on disk.
For immediate removal, or before
reusing a volume for another client or restoring a lake, stop ingestion and
dbt runs and clear **only** `ducklake-cache` on that volume. The next load
or build repopulates it. See [ADR 0095](../../docs/adrs/0095-share-ducklake-blocks-between-loads-and-builds.md).

### Start the development stack

```sh
(umask 077; cp deploy/compose/.env.development.example deploy/compose/.env.development)
# Fill it in, then:
./scripts/platform development up
DBT_NAMESPACE=dev ./scripts/platform development dbt build
./scripts/platform development down       # keeps the lake
```

The lake holds real source data, including personal data such as order contact
details. In directory mode, data and catalog live in Docker volumes. In bucket
mode, the bucket retains the data after containers stop. In both modes,
`down -v` deletes the catalog and run history. Losing that catalog makes
the lake unusable even when the bucket still holds every Parquet object.
Restore the catalog and the matching data together. Rotate the catalog
password with Postgres and the mounted file. If initialization fails on a
new, empty stack, fix the cause before recreating its empty volumes.

## Shared environments

This repository ships the `local`, `ci` and `development` targets. To run the platform on
a shared host against Snowflake, write your own Compose override for that host.
Give it separate identities, databases, schemas, metadata passwords and API
secrets, and mount credential files read-only for UID 10001. Follow
[ADR 0028](../../docs/adrs/0028-develop-locally-before-shared-snowflake-release.md):
validate changes locally first, then run the opt-in Snowflake acceptance tests
in each package before a shared release.

DuckLake backup credentials, scheduling, hold recovery and warehouse cutover are documented in the [backup runbook](../../docs/lake-backup.md).
