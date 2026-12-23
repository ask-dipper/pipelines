# Client configuration agent instructions

Scope: `packages/client-config/`. Inherit the root and parent-folder agent instructions.

Owns `client.yaml`: parsing it into a typed `ClientConfig`, the cadence lanes, the run tags every
code location shares, and the JSON Schema of each source block. Every other package and image
depends on it, so a runtime change here runs every CI lane. Start with
`packages/client-config/README.md`.

- Add a connector's sources in one module under
  `analytics_client_config/sources/` exporting `SOURCE` or `SOURCES` (ADR 0070);
  `Sources`, `LANES`, the registry's `blocks`, and `SOURCE_NAMES` derive from the
  discovered declarations. `packages/ingestion/docs/adding-a-source.md` lists the rest.
- A settings type or parser only one connector uses lives in that connector's module, never in
  `options.py`, `connections.py`, `tables.py` or `__init__.py`
  (`tests/test_sources.py`). Write a source's lane, `windowed`, `weekly_audit` and
  `history_trim` once on its declaration; `parse` and `schema` take the `Rules` it derives.
- Unknown keys are errors and every error names the file and the setting's path
  (`reader.py`). Keep both: people and Dipper act on these messages.
- `tests/fixtures/contract.json` records every setting users may rely on. After changing a
  setting, update it and run `python3 scripts/contract.py --write` from the repository root;
  removing or changing a setting is a breaking change that needs a CHANGELOG entry.
- Spell a run or job tag once, in `run_tags.py`; Dipper reads these tags
  (checked: `scripts/run_tag_spellings.py`).

## Commands

- `scripts/platform local check client-config` runs this package's checks.
- `uv run --directory packages/client-config analytics-client-config check PATH` checks one
  `client.yaml`.
