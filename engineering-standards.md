# Engineering standards

Each rule below is something a reviewer or an automated check can verify.
Rationale lives in the linked [ADRs](docs/adrs/README.md); this file does not
restate it. Rules marked *(checked)* name the gate that enforces them; the rest
are enforced in review.

## Package isolation

[ADR 0007](docs/adrs/0007-use-a-monorepo.md),
[ADR 0008](docs/adrs/0008-isolate-package-dependencies.md),
[ADR 0003](docs/adrs/0003-isolate-dagster-code-locations.md).

- Each Python package has a `src/` layout, its own `uv.lock`, and its own
  environment. No uv workspace joins packages.
- *(checked: `scripts/check-python.sh`)* Every imported dependency is
  declared in the importing package's `pyproject.toml`. Cross-package imports
  use the other package's public API; no underscore modules, relative paths
  into sibling packages, or `PYTHONPATH`/`sys.path` changes.
- Tests run against the installed package, not only an editable install.
- A runtime image contains only its own component's dependency closure.

## Ingestion

[ADR 0017](docs/adrs/0017-ingest-data-with-dlt.md); follow the
[guide to adding a source](packages/ingestion/docs/adding-a-source.md).

- Sources are orchestrator-agnostic
  ([ADR 0058](docs/adrs/0058-sources-are-orchestrator-agnostic.md)): a
  manifest of tables (key, and filter field or snapshot) and one entry point,
  `kit.windowed.load(source, env, (start, end), tables)`. The consumer picks
  the tables, window and time; the source imports no orchestrator and holds
  no client-specific code.
- Sources keep no progress of their own: no stored cursor, lookback,
  reconciliation, checkpoint or backfill code. dlt `incremental` takes its
  `initial_value` and `end_value` from the window. The in-repo Dagster
  (`kit.partitioned`) is a reference consumer: one asset per table,
  partitions, backfills, retries, late-data rereads and schedules.
- Each source declares its keys, filter field, update and deletion behavior,
  and lands source-shaped raw data with load metadata.
- Tests cover complete pagination, nested resources, and recovery from a failed
  load before incremental continuity is relied on.
- Pipeline state and datasets are isolated per environment. Runs that share a
  checkpoint or writable dataset are serialized.

## Freshness ownership

[ADR 0012](docs/adrs/0012-orchestrate-assets-with-dagster.md),
[ADR 0013](docs/adrs/0013-transform-data-with-dbt-core.md),
[ADR 0017](docs/adrs/0017-ingest-data-with-dlt.md).

| Owner | Owns | Must not contain |
| --- | --- | --- |
| Ingestion | Read the requested window or snapshot, handle pagination and load errors, report what was read | Business freshness targets, schedules, stale-data verdicts |
| Orchestration (Dagster) | Cadence, window planning, progress, coverage publication, concurrency, catch-up, running checks and alerting | Freshness thresholds of its own |
| Transformations (dbt) | Acceptable age, deadlines, warn/fail thresholds, source freshness checks | Extraction logic |

- The toolkit sets no freshness targets. Sources run on a configurable
  schedule; a client adds freshness thresholds when a business relies on the
  data. Pipelines should still be efficient, but no freshness guarantee drives
  their design.
- Changing a freshness threshold requires no ingestion change.
- A freshness check treats missing or unknown evidence explicitly; a recent load
  timestamp alone does not pass it.
- Freshness checks are tested with a completed-but-stale load and an empty
  successful extraction.

## Parse at boundaries

[ADR 0016](docs/adrs/0016-parse-data-at-trust-boundaries.md).

- Configuration, API responses, files, and persisted state are parsed into typed
  values where they enter the code. A parser returns a value or a specific error.
- A `cast` is not parsing. Untyped dictionaries do not pass through business code.
- Money keeps exact decimal precision; timestamps carry an explicit time zone.
- Parse errors name the source and field and exclude credentials and payloads.

## Strict typing

- *(checked: `scripts/check-python.sh`)* basedpyright runs in strict mode with
  `Any` reporting, per package, over source and tests. It also reports
  unnecessary ignore comments and unreachable code.
- Untyped third-party code is confined to small adapters with typed outputs.
- *(checked: `scripts/check_suppressions.py`)* A suppression names its
  diagnostic and gives a reason. No blanket ignores or error baselines.
- *(checked: `scripts/check_suppressions.py`)* `suppressions.json` caps each
  file's lint, type, format and pytest skip/xfail suppressions, and SQLFluff
  `-- noqa`. Counts only go down: after removing one, run
  `python3 scripts/check_suppressions.py --tighten`. Raising an allowance
  needs review.

## Tooling

| Concern | Tool |
| --- | --- |
| Python environments | uv, one lock per package |
| Python types | basedpyright (strict) |
| Python lint and format | Ruff |
| Python tests | pytest |
| SQL lint | SQLFluff with dbt templating |
| Transformation tests | dbt unit and data tests |

- Tool versions are pinned and configured in the repository.
  Local commands run the same gates in containers.
- Release startup never resolves or installs dependencies.
- A lint exception is local, names its rule, and says why (checked as above).
- *(checked: `scripts/check-python.sh`)* One shared `ruff.toml` selects the lint
  rules for every package. It caps function complexity at 15 and bans unused
  arguments and `print` in library code. Command-line entry points that print
  on purpose are listed in its `per-file-ignores`. pytest rejects unknown
  markers, unknown configuration keys and passing `xfail` tests.
- *(checked: `scripts/check-size.sh`)* New code stays within the size limits:
  function complexity 10, 4 parameters, and 400 lines per file that are not
  blank or comments. `size-limits.json` holds each existing file's excess over
  them, and excess only goes down: after shrinking a file, run
  `sh scripts/check-size.sh --tighten`. Split code by responsibility rather
  than raising an allowance, which needs review.
- *(checked: `scripts/check-scripts.sh`)* Pylint's duplicate-code check fails on
  12 or more similar lines between two files in a package's source.

## Tests

- Nontrivial behavior changes start with a failing test.
- Tests assert observable contracts, not private helpers.
- The ordinary suite is offline and deterministic: fixed inputs,
  injected clocks, temporary storage. Live checks need an explicit development
  target.
- *(checked: package pytest settings)* Tests reach no network host
  (`pytest-socket`): ingestion tests may serve HTTP on loopback, and the other
  packages open only Unix sockets, which event loops need. Tests run in
  `America/New_York` rather than UTC (each package's root `conftest.py`), and
  fail on warnings. A third-party warning is ignored only by its message,
  category and module, with a comment saying why.
- *(checked: `scripts/uncollected_tests.py`)* Every tracked `test_*.py` or
  `*_test.py` is collected: package tests sit under their `testpaths`, and
  `scripts/test_*.py` sit directly in `scripts/`.
- Do not write per-source or per-model tests for behavior already guaranteed by
  shared infrastructure or static checks:
  - **Client configuration (`packages/client-config/`):** source blocks,
    lanes, unknown keys, and `contract.json` snapshots are covered by generic
    registry, block, and contract tests; add per-source tests only for custom
    parsing or cross-field validation.
  - **Ingestion (`packages/ingestion/`):** `kit.partitioned` and
    `defs/sources.py` Dagster wiring (assets, jobs, schedules, coverage,
    partitions), `SettingsFile` generic field validation, `kit.windowed.load`
    manifest table descriptions, static raw table and column descriptions
    (`tests/test_raw_documentation.py`), and declared column shapes
    (`tests/test_raw_schema.py`) are tested once centrally. Test each source
    for its API protocol, pagination, windowing, nesting, row normalization,
    merge and idempotency, empty-account tables where applicable, and error and
    retry behavior. Do not add a per-source `test_*_dagster.py` file unless the
    source has custom Dagster orchestration outside `defs/sources.py`
    *(checked: `packages/ingestion/tests/test_source_architecture.py`)*.
  - **Transformations (`packages/transformations/`):** dbt generic tests
    (`not_null`, `unique`, `accepted_values`, `relationships`),
    model/column/PII declarations, and trivial `CAST`/rename pass-throughs are
    covered by dbt and static model checks. Write staging tests for real SQL
    transformations: deduplication, joins, filtering, date/time-zone conversion,
    sign/money math, null/empty-string coercion, and deletion handling.
  - **Scripts (`scripts/`):** test scripts with nontrivial logic (parsers,
    git/container workflows, release tooling); do not add unit tests that
    merely restate simple repository checks already executed in CI.
- When a change centralizes behavior or adds a generic check, delete the
  superseded per-instance tests in the same change.

## Governance enforcement

Governance has three categories. Do not give organizational preferences the same
blocking weight as consumer safety.

| Category | Enforcement |
| --- | --- |
| Security and correctness | Block missing privacy decisions, unsafe access, failing required tests, incorrect values and namespace/identifier collisions. Keep forward-only layer enforcement. |
| Consumer interfaces | Review the toolkit's published staging interface in `contract.json` and each client's published marts. Other internal models are not stable consumer contracts. |
| Internal conventions | Prefer native dbt/SQLFluff configuration and lightweight review. Descriptive naming preferences do not block a change. |

- Before adding a custom declaration or validator, name the concrete failure it
  prevents and explain why native tooling or an existing check is insufficient.
  Its benefit must justify the contributor's authoring and maintenance burden.
- Generate mechanically derivable metadata. Native test severity determines
  blocking behavior; composite-key tests are matched by their columns. Generate
  proposed source-field inventories.
- Generation does not approve a change. Review source retirements; never
  silently replace the reviewed inventory. Privacy decisions,
  business meaning, grain and consequential correctness checks remain explicit.

## Transformation naming

- Prefer `stg_<source>__<entity>`, `int_<entity>__<purpose>`,
  `fct_<event_or_process>` and `dim_<entity>`, with plural entities and familiar
  business terms. Prefer descriptive names over execution-order prefixes,
  lifecycle placeholders and ad hoc copy/version suffixes. Review these choices;
  do not maintain a custom vocabulary validator.
- *(checked: layer dependency check)* Models stay in their layer folders, with
  matching layer prefixes. Staging retains `stg_<source>__<entity>` because the
  checker uses the source segment to enforce source-local staging dependencies.
  Aliases do not determine logical layer or grant access.
- *(checked: identifier and schema checks)* Persisted identifiers fit the
  portable 255-character limit and do not collide case-insensitively. Schemas use
  `<namespace>_<layer>`; seeds, snapshots and stored test failures use
  `<namespace>_seeds`, `<namespace>_snapshots` and `<namespace>_test_failures`.
  Raw schemas belong to ingestion. Schemas use lowercase unquoted names.
- Every model output column declares its name, description and explicit privacy
  decision. Actual outputs must match this inventory, including ephemeral
  ancestors, so omitting an internal type never hides an unclassified output.
- Published marts declare every type. Internal types are optional except where
  correctness metadata needs them: money, counts, quantities and explicit
  currency/temporal associations. When supplied, types must match actual outputs,
  including decimal precision and scale; they are not compatibility promises.
- Prefer `<entity>_id`, `<event>_at`, `<event>_date`, `is_`/`has_` booleans,
  `<meaning>_amount`, `<entity>_count` and `<thing>_quantity`. Prefix/suffix style
  does not block a change. Recognized amounts, counts and quantities still
  require exact-decimal, integer and numeric types respectively.
- Money keeps exact decimals. Published amounts expose their currency locally.
  Internal currency and temporal metadata are optional: document meaning and
  test conversions where they originate rather than repeating metadata through
  every model. Explicit associations are validated, including parent currency
  join keys and a correctness test when used.
- Published instants declare UTC; published dates declare a source-calendar-date
  basis or a source instant and conversion zone. Tests establish actual conversion
  correctness, including relevant midnight, daylight-saving and fallback cases.
- Published identities distinguish source identities from explicitly defined
  analytical identities. Source IDs remain source-qualified at the consumer
  interface. Use the meanings in [the glossary](GLOSSARY.md).

*(checked: [model checks](packages/transformations/README.md#model-checks) and
output validation in fixture builds)* Ordinary container checks run static
checks and executed DuckDB fixtures. Development Snowflake acceptance verifies
identifier isolation before shared activation; local evidence does not replace
that deferred gate.

## Transformation contracts and tests

[ADR 0022](docs/adrs/0022-publish-marts-through-forward-only-transformation-layers.md).

- *(checked: [layer dependency check](packages/transformations/README.md#layer-dependency-check))*
  Models sit in their layer folder and depend only forward.
- Each model documents its grain and key, and tests the key for uniqueness and
  non-null where it promises them.
- Marts declare every column type, test consequential business rules, and
  reconcile against upstream data.
- Incremental models have repeat-run, update, and deletion tests alongside a
  full-refresh test.
- Each check uses native dbt severity: `error` fails the build and `warn` is
  informational. No duplicate blocking flag is required. A warning never
  satisfies a required correctness check.
- *(checked: `packages/transformations/tests/conftest.py`)* CI cost follows the
  change ([ADR 0026](docs/adrs/0026-scale-dbt-checks-with-the-change.md)). A
  test that executes real dbt project nodes declares them with
  `pytest.mark.dbt`. Test each rule at its cheapest reliable level, and build
  the whole project only when the whole project is the subject.

## Personal-data classification and exposure

- Every root-project dbt model, source, seed and snapshot column declares
  `config.meta.pii: true` or `config.meta.pii: false`. Strings, nulls, missing declarations and model-wide defaults are not decisions.
- The initial restricted PII category covers personal names, email, phone,
  street addresses, precise coordinates and free text that can contain personal
  details. Treat tax identifiers and unstructured customer metadata as restricted.
  Customer/source IDs, city and postal code are outside this initial category,
  subject to explicit exposure review. `pii: false` is not a claim of anonymity
  or legal certification.
- Authors make explicit classifications; reviewers assess their accuracy.
  Derived fields need their own decision. Do not infer or propagate classifications
  through lineage.
- *(checked: transformation model checks)* Missing
  classifications fail, including disabled
  definitions. The current declared-field inventory has no legacy exceptions.
  New or changed fields require declarations and existing declarations cannot be
  removed while keeping the field. The reviewed transformation
  `source_fields.json` inventory guards against deleting source declarations,
  including disabled sources. Generate proposed additions alongside new source declarations;
  remove entries only for reviewed retirement from ingestion and consumers.
  These checks do not discover arbitrary undeclared warehouse columns.
- Classification, exposure approval and a user's access grant are separate.
  Until the platform has named-user
  authentication, approved-field access and minimal auditing, restricted PII
  stays out of marts and any consumer-facing interface.
- The data owner approves initial classifications and exposure decisions and
  records the approval with the change. Existing exposure is not
  automatic approval. Later privacy/legal review, retention, deletion requests
  and general raw-warehouse access governance remain separate work.

## Materialization

[ADR 0037](docs/adrs/0037-build-marts-in-place-in-the-serving-warehouse.md).

- Staging and intermediate models are views unless measured cost says otherwise.
- dbt builds marts in place in the serving schema, as tables. Tests run in the
  same `dbt build`; a failing test stops the models downstream of it.
- Incremental models are introduced only on measured need, with keys, deletion
  behavior, and full-refresh recovery defined.

## DuckDB, DuckLake, MotherDuck and Snowflake

[ADR 0028](docs/adrs/0028-develop-locally-before-shared-snowflake-release.md),
[ADR 0038](docs/adrs/0038-serve-each-client-from-ducklake-or-snowflake.md),
[ADR 0096](docs/adrs/0096-add-motherduck-as-a-serving-warehouse.md).

- Single-user development uses local DuckDB files. Deterministic CI fixtures
  remain separate from private real-data experiments.
- Each worktree owns its writable database and ingestion state. Stop all handles,
  checkpoint and close before making an independent copy. No hot filesystem copy,
  shared writable file, or shared source checkpoint across branches.
- Keep one set of transformation models across backends. DuckLake runs on the
  DuckDB adapter, so database-specific SQL remains in adapter-dispatched macros
  with implementations for DuckDB and Snowflake. Ordinary executed checks use DuckDB; compilation does not
  prove Snowflake compatibility.
- Before shared Snowflake activation, execute representative type/value parity
  and privacy checks in explicit development targets with an approved compute
  budget. These checks are deferred, not waived or passed by local results.
- Warehouse credentials never appear in connection strings that a database can
  repeat in an error. DuckLake catalog passwords reach libpq through
  `PGPASSWORD`.
- Local-only work must not make a shared deployment reference mart columns that
  its serving schema does not have yet. Remote inspection/changes need approval.

## Containers and releases

[ADRs 0001 to 0005](docs/adrs/README.md),
[ADR 0021](docs/adrs/0021-run-data-changes-as-orchestrated-pipeline-work.md),
[ADR 0036](docs/adrs/0036-upgrade-clients-one-at-a-time-on-pinned-toolkit-versions.md).

- Images build from pinned bases and locked dependencies, run as non-root, and
  carry no developer tools.
- Secrets never appear in source, images, build arguments, or logs.
  *(checked: gitleaks in CI and the `.githooks/pre-commit` hook)* Allowlist
  only documented fixture values in `.gitleaks.toml`.
- *(checked: `scripts/client_identifiers.py` in `platform ci check` and the
  `.githooks/pre-commit` hook)* No client's name, handle or codes in a tracked
  file: the repository is public, so fixtures use made-up values. Add a new
  client's identifiers with `python3 scripts/client_identifiers.py --add`.
- *(checked: `scripts/staged_files.py` in the `.githooks/pre-commit` hook)*
  No data files (Parquet, DuckDB, CSV, spreadsheets and similar) outside a
  package's `tests/fixtures/`, and no file over 500 KB except `uv.lock`.
- Only launcher services mount the Docker socket.
- *(checked: `scripts/test-release.sh`)* A release is a set of images built
  from one commit and labeled with the toolkit version and that commit.
- A change users would notice has a `CHANGELOG.md` entry under
  `## Unreleased`, naming its upgrade step or saying there is none. An entry
  for a change of shape in `contract.json` starts with "Breaking:": a
  removed, renamed or retyped model, column, setting, field, job, run
  setting or tag, or an optional setting made required. A changed tuning
  value, such as `days_per_run`, is not one
  ([ADR 0076](docs/adrs/0076-reserve-major-versions-for-shape-changes.md)).
  An entry for a fix that changes nothing else starts with "Fix:".
  *(checked: `scripts/ci_docs.py`)* A change to `contract.json` changes
  `CHANGELOG.md` too.
- A push to main is nightly: once the checks its change needs pass, the
  `check` workflow moves the `nightly` tag and prerelease to it
  ([ADR 0083](docs/adrs/0083-ship-nightly-on-each-push-and-stable-each-night.md)).
  Each night, or when the workflow is started by hand on main, a
  `## Unreleased` with entries makes a stable release once the whole check
  and the upgrade rehearsal pass
  ([ADR 0082](docs/adrs/0082-release-every-passing-push-to-main.md)). The
  `release` job (`scripts/release.py`) raises `VERSION`, moves the entries
  under it, sets the sample client's pin, commits "Release v<version>", tags
  it and publishes a GitHub release. A "Breaking:" entry makes a major
  version, a release of "Fix:" entries only a patch, and any other a minor
  one. *(checked: `scripts/ci_docs.py`)* Only that job changes `VERSION` and
  `examples/sample-client/toolkit.env`. Pull after a stable release. To retry
  a failed `release` or `nightly` job, re-run the run's failed jobs. A machine
  builds a version's images with `./scripts/platform local release
  v<version>`, or nightly's with `./scripts/platform local release nightly`.
- Recoverable state lives outside container layers, with a documented backup or
  rebuild path.
- Clients pin a toolkit release (ADR 0036). Make breaking changes directly,
  update the published contract beside the code, and document upgrade steps
  in `CHANGELOG.md` (ADR 0042). Do not keep migration shims.
- Shared-environment data changes are stated in the PR and run as Dagster runs
  after deploy. Single-user local experiments follow ADR 0028; they authorize
  no remote or source-access changes.

## Environment isolation

[ADR 0006](docs/adrs/0006-isolate-development-and-production-environments.md).

- Local and ordinary CI commands default to fixtures.
- Live integration and deploy commands require an explicit target and never fall
  back to production.
- Each environment has its own credentials, writable targets, metadata store,
  ingestion state, caches, networks, and volumes. Development identities cannot
  write production.
- Logs include run and target identifiers and never secrets.

## Documentation and work tracking

- Follow the [delivery policy](docs/delivery-policy.md) for source delivery,
  stage acceptance, active-work limits, simplicity, and issue structure.
  Technical requirements remain in these standards.
- Behavior, contract, or procedure changes update the owning documentation in
  the same PR.
- *(checked: ingestion and transformations package checks)* Every
  maintained data definition has a nonblank description beside its definition:
  raw tables and columns (including evidence tables), dbt layers, models,
  sources and output columns.
  Describe meaning, not the name; measures state units and important
  exclusions. Checks cover disabled-by-default definitions. Checks enforce
  presence; review checks accuracy.
- Architectural decisions go in numbered ADRs; superseded decisions are marked,
  not edited away.
- Meaningful engineering changes (features, fixes, substantive refactors,
  infrastructure, and policy) have an issue in the project's tracker before
  work starts. Typos, formatting, and brief read-only exploration do not.
- One outcome per issue. The PR and the final handoff cite the issue.
- Do not put tracker identifiers in code, test names, environment variables or
  durable documentation. Describe the behavior instead; the tracker and pull
  requests hold the history.
- Shared agent instructions and skills live in `.agents/`
  ([repository instructions](.agents/AGENTS.md)).
