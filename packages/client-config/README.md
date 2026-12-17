# Client configuration

The `analytics_client_config` package reads a client's `client.yaml`: which sources load, their
schedules, the warehouse, the reporting time zone, alerts, when the client's dbt project builds,
how long a DuckLake keeps its history, and the client's own pipes. Every toolkit service reads the file through it and stops at startup
if it does not parse ([ADR 0030](../../docs/adrs/0030-ship-a-toolkit-with-one-deployment-per-client.md)).
The [sample client](../../examples/sample-client/README.md) has a complete `client.yaml`.

Use the integer `1` for `version` and an IANA name such as `America/New_York`
or `UTC` for `reporting_time_zone`. Each key can appear only once in a mapping.
Nest connection settings under a connection name. Only sources using the shared
windowed parser can enable history trimming.

In `contract.json`, `client_yaml.blocks` defines source and pipe settings.
The `settings` index derives their paths from those schemas, including table
schedules and audit times. Dipper uses the index to discover sources.

| Module | What it holds |
| --- | --- |
| `__init__.py` | `ClientConfig`, `Sources`, each source's connector (the outside tool it loads from), and `parse` and `load`, which return the typed config or raise `ConfigError` naming the file and the setting |
| `yaml_loader.py` | Checks duplicate keys and reports YAML syntax locations |
| `reader.py` | The reader that walks a mapping and names each setting's path in its errors |
| `__main__.py` | The `analytics-client-config check` command below |
| `schedules.py` | A source's `schedule` block: its cadence within the lane, `at`, companion audit times and the `calendar` on each ([ADR 0063](../../docs/adrs/0063-let-a-client-name-the-time-of-day-a-daily-load-runs.md), [ADR 0077](../../docs/adrs/0077-pair-source-refreshes-with-described-audit-schedules.md)) |
| `schema.py` | The JSON Schema helpers source and pipe blocks share, including the `schedule` and `calendar` schemas |
| `calendars.py` | Optional windows, pauses, exclusions and dependencies on a refresh or audit, checked against the lane across all windows |
| `lanes.py` | The cadences each lane allows, fastest first ([ADR 0040](../../docs/adrs/0040-schedule-sources-by-lane.md)) |
| `pipes.py` | The client's own pipes that load on a schedule ([ADR 0050](../../docs/adrs/0050-load-a-clients-published-pipes-on-a-schedule.md)) |
| `pipe_repository.py` | Checks the client repository’s commit history for pipe names, including pipes since removed. `load` retains the repository path and pipes folder for this lookup; `parse` has no repository. |
| `ducklake_cache.py` | The shared [DuckLake read cache](../../docs/adrs/0095-share-ducklake-blocks-between-loads-and-builds.md) for ingestion and dbt |
| `platform.py` | Settings around the sources: failed-run alerts, dbt builds and how many days of history a DuckLake keeps ([ADR 0078](../../docs/adrs/0078-keep-a-week-of-ducklake-history.md)) |
| `sources/` | One module per connector declaring each source's lane and block: the settings type, its parser and its JSON Schema side by side ([ADR 0070](../../docs/adrs/0070-declare-each-source-once-in-each-package.md)). `sources/__init__.py` holds `SourceDeclaration`, which works out a source's lane and audit times once (`rules`) and hands them to both |
| `options.py` | The blocks several connectors' sources share: `Windowed` and `Refreshed` |
| `connections.py` | Reading named connections and the tables one lists, whatever the connector |
| `tables.py` | A SQL connection reads each `SqlTable` as a `SqlSnapshot` (replace or keep history) or a `SqlWindowedTable` (merge on a key and optionally prune deletions) |
| `migrations.py` | Canonical raw dataset/target names and resolution of the ordered renames in each source's `legacy_raw_schemas`, including `<connection>` templates (`SchemaRename`, `renames_for_source`, `renames_for_config`, `migration_fingerprint`) |
| `legacy_state.py` | Payload-free detection of pending legacy dlt load packages and atomic status-file helpers (`pending_legacy_roots`, `pending_migration_sources`, `write_pending_status`, `read_pending_status`) |
| `ducklake_storage.py` | Where a DuckLake keeps its Parquet data, a folder or a bucket, and the bucket's writer file, for writers and dbt alike |
| `environments.py` | The `ANALYTICS_ENVIRONMENT` values, listed once for every package |
| `run_tags.py` | The run and job tags every code location spells the same way |

For Shopify Orders, inventory history, sessions, and landing pages, `retain_from` is the date set by a
confirmed history trim. `history_start` is the first day the loader can request. It can be later
than `retain_from`, but cannot be earlier. An unset `retain_from` leaves the existing behavior
unchanged.

Check one file:

```sh
uv run --directory packages/client-config analytics-client-config check /path/to/client.yaml
```

Run the package's checks with `./scripts/platform local check client-config`.
