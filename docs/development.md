# Development setup

How to set up a checkout for day-to-day work. Start with the
[quickstart](../README.md#quickstart).

## Worktrunk worktrees

Install [Worktrunk](https://worktrunk.dev/) and `uv` for automatic host
development setup. Container checks remain the validation path
described above. Enable directory switching with `wt config shell install`.

```sh
wt switch --create my-change
```

The shared [Worktrunk config](../.config/wt.toml) runs
[`scripts/worktree-setup.sh`](../scripts/worktree-setup.sh) synchronously when a
worktree is created. Worktrunk asks you to approve the hook on first use.
Your personal Worktrunk `worktree-path` setting controls its location;
`.worktrees/` is ignored for nested worktrees.

Setup copies `deploy/compose/.env.local` from the primary checkout if it exists.
Keep it local-only. An existing destination file is preserved, the copy
receives owner-only permissions, and a symlinked source is rejected.

It runs `uv sync --frozen` independently in each Python package
(`packages/client-config`, `packages/ingestion` and `packages/transformations`),
the isolated `packages/transformations/lineage` CLI environment, and
`deploy/dagster`, including
declared development dependencies. Each Python project gets its own `.venv`; lockfiles stay fixed.
To retry setup or prepare an existing checkout, run from its root:

```sh
sh scripts/worktree-setup.sh /absolute/path/to/primary-checkout
```

Each checkout's local stack is named after its folder (`analytics-<folder>`),
so worktrees keep separate volumes. To run two stacks at once, select distinct
ports:

```sh
DAGSTER_PORT=3100 DOCS_PORT=8180 ./scripts/platform local up
```

The `local` target reads `deploy/compose/.env.local` when it exists and the
fixture example otherwise. Use the same ports for subsequent commands. See
[deployment configuration](../deploy/compose/README.md) for details.

## Agent MCP configuration

`.agents/mcp.json` is the canonical project MCP configuration. `.pi/mcp.json`
and Claude Code's root `.mcp.json` symlink to it, matching the shared skills setup.

The Dagster MCP server runs through `uv` in an isolated tool environment, using
a pinned upstream commit and MCP SDK version. Install `uv` and restart the agent
to load the configuration; Pi requires project trust and Claude Code may prompt
for project MCP approval.

The server starts and exposes its tools before a Dagster project exists. Tool
calls require a running Dagster instance at `http://localhost:3000/graphql`.
Once the project is ready, start its local Dagster webserver on port 3000.
