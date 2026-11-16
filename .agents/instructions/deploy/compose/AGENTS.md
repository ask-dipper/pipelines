# Compose deployment agent instructions

Scope: `deploy/compose/`. Inherit the root and parent-folder agent instructions.

Owns container builds and local, CI and development service wiring.
Start with `deploy/compose/README.md` and the relevant deployment ADRs.

Use `scripts/platform <target> config`, `up`, and `smoke` as applicable.
The `development` target needs explicit configuration and never falls back
to another target.
