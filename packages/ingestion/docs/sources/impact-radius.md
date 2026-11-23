# Impact Radius actions
`impact_radius.source.load_actions(env)` reads the Impact v14 `Actions` list
with dlt's declarative REST API source. It is local-only and has no dbt models
yet. With `impact_radius` listed in `client.yaml`, the code location registers
the manual `impact_radius_actions_load` job, which run monitoring stops after
900 seconds.

- **Window.** Each run reads actions whose action date falls in the last three
  days. Impact limits one date filter to 30 days.
- **Pages.** Pages are numbered from 1 up to the response's `@numpages`, with
  20,000 actions per page.
- **Updates.** Rows merge on `Id`, so a rerun updates the actions it returns.
  An older action that changes upstream is not revisited, and nothing is
  deleted. A gap of more than three days between runs is not backfilled, so
  the table is not a complete or current ledger of every action.
- **Requests.** dlt's default HTTP session retries rate limits and server
  errors and gives each request a timeout.
- **Fields.** Only the documented fields in `impact_radius.source.FIELDS` are
  kept, all as source text. Customer contact and network fields are dropped
  before loading.
- **Recovery.** A failed load keeps its package, and the next run loads it
  before reading again.

`impact_radius.json` holds `account_sid`, `auth_token` and `campaign_id`, the
numeric program ID as a string. Impact requires the program; find its ID in
the Impact dashboard. The run loads
`raw_impact_radius.actions` in
`<state root>/impact_radius/local/impact_radius.duckdb`.
