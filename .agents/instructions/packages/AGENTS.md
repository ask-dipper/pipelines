# Packages agent instructions

Scope: `packages/`. Inherit the root and parent-folder agent instructions.

Owns independently buildable platform components and their dependency boundaries.
Read each component's README and scoped guide. Keep dependency declarations,
lockfiles, and build environments owned by that component.

Run `scripts/platform local check [ingestion|transformations|client-config]` for
installed-package checks. It checks what differs from `main`, one run at a time
on the machine; do not run pytest on the host. The full check runs only in CI. Maintain independent locks; shared runtime versions
must pass `scripts/check-versions.sh`.
