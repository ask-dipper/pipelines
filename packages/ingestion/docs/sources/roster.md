# Roster
`analytics_ingestion.roster.source.load(env)` reads Roster's v2 API with dlt's
declarative REST API source and loads dataset `raw_roster`. It loads to the
client's warehouse remotely, like the other kit sources. dlt pages, retries,
keeps the cursor and merges; the code here is what Roster's API needs beyond
that, each quirk a named setting with the observation behind it.

| Module | Responsibility |
| --- | --- |
| `roster/tables.py` | Each table's endpoint, columns and row shape |
| `roster/source.py` | API settings, the routine run and requested days |
| `roster/reread.py` | The reread, lookups by ID and recorded deletions |
| `defs/roster.py` | Asset `raw/roster/roster_raw`, jobs `roster_load` and `roster_reread`, and their schedules (stopped by default) |

| Setting | Meaning |
| --- | --- |
| `sources.roster` in `client.yaml` | Lists the source; without it nothing registers |
| `schedule.refresh` | Load [cadence](../client-configuration.md#schedules-and-lanes), `daily` or `weekly`. A `schedule` block also adds the weekly reread. It takes no `start`: a run reads from where the last one stopped |
| `roster.json` | `{"api_token": "..."}`: a Roster API token |

| Table | Content | Read by |
| --- | --- | --- |
| `attributions` | Orders Roster credits to an ambassador | `updatedAt` |
| `referral_rewards` | Commission or points earned for a referral | `updatedAt` |
| `clicks` | Clicks on referral links | `createdAt` |
| `contacts` | Ambassador profiles | In full, every routine run |
| `deletions` | Rows a reread confirmed Roster deleted | |

- **Routine run.** `roster_load` with no settings reads the three dated
  tables from three days before the newest time already loaded until the run
  started, and every contact. Rereading three days on every run replaces
  proving each read complete: a row a read missed because rows moved between
  pages is read by the next run. The first run starts three days before it
  began, and no later run reads from before that.
- **History.** `roster_load` with a `start` day, and optionally an `end`,
  reads the dated tables over those UTC days and leaves the cursor where it
  was. A stretch longer than 30 days is read in pieces, each loaded before
  the next is read, because Roster slows down as a date window widens.
- **Reread.** `roster_reread` reads the last `days` days (120 by default) of
  attributions and rewards again. It picks up fields Roster changes without
  moving `updatedAt`, such as an order's status. A row in those days that the
  reread did not return is looked up by ID: one that exists is loaded again,
  and one Roster answers 404 for goes into `deletions`. The row stays in its
  table. It is deleted while its `_synced_at` is before its `confirmed_at`
  in `deletions`; if Roster returns it again, a later read makes it live.
- **Contract.** Each table keeps only the columns declared in
  `roster.tables`, named as dlt names nested fields (`order__total_price`).
  Keys are whole numbers. Every other value stays text in JSON's spelling, so
  no number or time is reinterpreted at load. A field Roster adds is ignored
  until it is declared. Every row carries `_synced_at`, the start of the last
  run that read it.
- **Keys and repeats.** Rows merge on Roster's ID, so a rerun updates rows and
  never duplicates them. A short but successful contacts read cannot remove
  contacts already loaded.
- **Slow rewards.** Roster can take a second or more per reward row, and its
  gateway answers 504 at 120 seconds. A read that times out is repeated with
  the next smaller reward page: 250, 50, then 10. A routine run starts at 50.
- **Recovery.** A failed read loads nothing and leaves the cursor, so the
  next run reads the same window again. A failed load keeps its package, and
  the next run loads it before reading.
- **Coverage.** A routine run publishes `roster` as complete until the run
  started. Requested days and a reread publish nothing.

Known limits, accepted when the pipeline was first built against one account
on 2026-11-16 and 2026-11-17:

- A deletion, or a change that does not move `updatedAt`, is not seen until
  the next reread, and never on rows last updated before the reread's days.
- A row Roster holds that no read has ever returned cannot be looked up by
  ID. That was about 1 in 10,000 rows of a 30 day reread.
- After a long stop, the routine run's one window is wide and may time out.
  Load the missed days with a `start` first.
- Contacts are never marked deleted.

Staging reads these tables as the `roster` dbt source, and leaves out the
attributions and rewards that are deleted by this rule. Raw keeps them.

Local runs load `<state root>/roster/local/roster.duckdb`. Both jobs carry
`analytics/exclusive-resource=roster`, so one writes at a time. Run
monitoring stops a load after two hours and a reread after eight.
