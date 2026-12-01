# Dagster control plane agent instructions

Scope: `deploy/dagster/`. Inherit the root and parent-folder agent instructions.

Owns instance configuration and code-location registration.
Start with `deploy/dagster/README.md`. Component definitions belong in their packages.

Enforce `engineering-standards.md#freshness-ownership`: orchestration schedules
work from `client.yaml`, within each source's cadence lane. Own catch-up and
run coordination; keep freshness thresholds with their data contracts.

Use `scripts/platform local up` and `smoke` to verify both code locations and
fresh run containers. Preserve matching runtime pins, serialized DuckDB
writes, and the limit on each run lane (ADR 0057).
