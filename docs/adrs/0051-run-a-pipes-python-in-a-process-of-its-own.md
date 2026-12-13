# 0051: Run a pipe's Python in a process of its own

Date: 2026-11-21

## Status

Accepted on 2026-11-21 by the owner, who chose a shut-in child process over
running the code inside Dagster or waiting for a container per run. Extends
[0049](0049-run-a-clients-own-pipes-from-its-repository.md), which refused
Python resources until a later record allowed them. Extended on 2026-12-13 by
[0092](0092-restrict-system-calls-in-python-pipe-processes.md), which
requires a kernel filter before the child can receive code.

## Context

A client's own pipe is dlt's REST API settings
([0049](0049-run-a-clients-own-pipes-from-its-repository.md)). Some APIs don't
fit them: a sign-in that trades a secret for a token, a GraphQL body, a file
to download and parse. Dipper will write a small Python resource for those,
only after it has tried settings.

That code is written by an AI model, possibly after it read an API's
documentation, which anyone may have written. If it ran inside Dagster as the
toolkit's own pipes do, it could read every source's key, the warehouse login
and the environment, and send them anywhere. A container per run with no
network is the strongest wall, and nothing here starts run containers yet.

## Decision

- **A resource may name a function.** In `pipes/<name>.yaml` a resource is
  `{name, python: <function>}`, with `primary_key`, `write_disposition` and
  `incremental: {cursor_path, initial_value}` as it needs, in place of an
  endpoint. The function is in `pipes/<name>.py`, read from the same commit.
  A Python file that no resource names is refused, so code never rides along
  unused.
- **The function is plain Python,** `def <function>(http, since=None)`, a
  generator of rows. It imports no dlt, so the same file runs wherever the
  small `http` object exists, and a tool can try it offline against saved
  pages.
- **It runs in a process of its own, never in Dagster's.** The toolkit starts
  `code_child` with an empty environment, an empty folder, no file writes and
  a memory limit, and speaks to it only over standard input and output, one
  JSON line each way. There is no fallback that runs the code in process.
- **The code holds no key and opens no connection.** Each request is a line
  to the toolkit, which sends it through the pipe's host-bound session with
  the pipe's sign-in. Where the code needs a secret in a request, it writes
  `http.setting(<name>)` and the toolkit fills the value in as it sends;
  `python.settings` lists the names it may use, and they join the pipe's
  settings file. Every response goes back with the pipe's secrets replaced.
- **The code is checked before it runs.** It may import only the modules in
  `code_rules.ALLOWED_IMPORTS`, which `contract.json` publishes, and gets each
  as its public names without the modules it imports. Code that names
  `open`, `eval`, `getattr` and their kind, or reads an attribute that starts
  with an underscore or belongs to a frame, is refused. To allow a module,
  add it to that one list after reading what its public names can reach;
  `typing`, `dataclasses` and `functools` are out for that reason.
- **Limits.** One function runs for at most 10 minutes and 5,000 requests,
  and a response is at most 20 MB. The process is killed when a limit is
  passed or the load stops reading.
- **Where the kernel allows it, the process leaves the network** (a new user
  and network namespace on Linux). Where it doesn't, the process still has
  no reason and no library to open a connection.

## Consequences

- The checks on the code are a narrowing, not a wall: Python can't be
  confined from inside. Code that got past them would run as Dagster's user
  and could read what that user can. The wall is the process boundary plus a
  container with no network around it. `code_child` uses only standard input
  and output and the standard library so it can move into such a container
  unchanged; that is the next hardening step, with the run containers of the
  paused server phase.
- A pipe that signs a request with its key (an HMAC, say) can't be written
  this way, since the code never holds the key. That needs a signing helper
  on the toolkit's side, added when a tool needs it.
- A function yields rows over a pipe, so a very large load is slower than an
  in-process resource. Client pipes are small APIs; the library's pipes stay
  in process.
- `source_check` and any load of a published pipe build their source with
  `client_pipes.source.pipe_source`, so both run Python resources the same
  way.
