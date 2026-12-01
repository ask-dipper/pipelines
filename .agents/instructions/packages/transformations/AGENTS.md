# Transformations agent instructions

Scope: `packages/transformations/`. Inherit the root and parent-folder agent instructions.

Owns the dbt project, transformation models and tests, and the model checks.
Start with `packages/transformations/README.md` and the local project configuration.

Enforce `engineering-standards.md#freshness-ownership`: this package owns source
and model freshness expectations, measurement rules and warning/failure checks,
when a client defines them. Dagster uses the client's configured schedules;
a scheduled run does not establish freshness.

## Commands

- `scripts/platform local check transformations` runs this package's checks,
  including `dbt parse`, the model checks and SQLFluff.
- `scripts/platform local dbt <arguments>` runs dbt against the checked-out
  toolkit package in the client's root project on local DuckDB.
- `scripts/platform local dg transformations <arguments>` runs `dg` against this project.

A test module that executes models of the real dbt project declares them with
`pytestmark = pytest.mark.dbt(<selectors>)`; the suite fails undeclared execution.
CI uses the declarations to skip tests a change cannot affect (ADR 0026,
`tests/dbt_selection.py`).

Keep the dbt project inside this package and include it in the built wheel.
Keep published staging models in the release contract. dbt builds client marts
in place, with their tests in the same `dbt build` (ADR 0037).
