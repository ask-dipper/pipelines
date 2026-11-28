# 0062: Read seeds and snapshots from every layer

Date: 2026-11-27

## Status

Accepted on 2026-11-27 by the owner, so a client's marts can use a small table
someone keeps as given and a record of how a table changed. Amends
[0061](0061-delete-data-through-named-jobs.md): `dbt_model_drop` also drops a
removed seed or snapshot. Settles, for seeds and snapshots, the exceptions for
auxiliary resources that [0022](0022-publish-marts-through-forward-only-transformation-layers.md)
left to implementation design.

## Context

The layer check let only a staging model read a seed or a snapshot, as if each
were a raw source. A client that keeps a short reference list as a seed, or
records each version of its products with a snapshot, needed a pass-through
`stg_` model for each before a mart could read it. That model renamed and cast
nothing: a seed's columns are typed in its YAML, and a snapshot reads a model
or a source that is already shaped. The pass-through added a file to write,
check and keep, and a staging name, `stg_<source>__<entity>`, with no source
behind it.

dbt never drops the relation of a node that is gone. `dbt_model_drop` deleted a
removed model's table, but a removed seed or snapshot left its table in the
environment's seeds or snapshots schema.

## Decision

- **Every layer reads seeds and snapshots.** Staging, intermediate and mart
  models may `ref()` a seed or a snapshot. Sources and models of other
  installed packages stay staging inputs.
- **One drop job for the client's dbt nodes.** `dbt_model_drop` keeps its name
  and its setting, `model`, and drops the relation of that name in the
  environment's seeds and snapshots schemas as well as its model schemas. It
  still refuses while any node of the client project's latest commit, enabled
  or not, is called or aliased that name, or the toolkit's package has it.
  dbt names are unique across models, seeds and snapshots, so one name says
  what to drop.

## Consequences

- A seed or snapshot needs no staging model before a mart reads it.
- A snapshot's table holds history no build can recreate. The job drops it as
  it drops a model's table; the caller decides who may start it and asks a
  person first, as 0061 leaves who may start a drop to the caller.
- `contract.json` does not change: the job, its setting, lane and metadata are
  the same.
