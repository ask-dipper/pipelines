# 0070: Declare each source once in each package

Date: 2026-12-01

## Status

Accepted by the owner on 2026-12-01, after giving two sources named
connections changed forty files.

## Context

Nothing in the toolkit declares a source. What the toolkit knows about one is
spread over lists that each began as one feature: the fields and parse calls
of client.yaml's sources, the lanes, the published block shapes, the settings
forms, the declared and inferred columns, a Dagster definitions module per
source, the sources that take named connections, the sources whose staging is
shared by their connections, the sources whose history can be trimmed, two
gates per source in `dbt_project.yml`, and the map from dbt sources to
ingestion's column snapshots.

Adding a source edits most of them. Giving VeraCore and Google Sheets named
connections changed forty files outside tests. Some lists say the same thing
twice with nothing to hold them together: whether a source's staging reads
every connection is said in the dbt source's `meta`, in a Python set in
ingestion, in two `dbt_project.yml` gates and in the Jinja that names the
source's database and schema. A source added to one and not another fails
silently, such as a drop that leaves the source's staging views behind.

Shared code also names sources. The job that deletes any source's data
branches on Shopify and Loop Returns to find a dataset and catches Shopify's
error type; the job that trims history is named for any source and is built
from Shopify's modules.

Packages keep independent dependencies
([0008](0008-isolate-package-dependencies.md)), and dbt cannot import Python,
so one declaration for the whole repository is not available.

## Decision

- **One declaration per source in each package that knows it.** Client
  configuration declares the source's block: its settings, lane, connector
  and whether it takes named connections. Ingestion declares its settings
  form, its columns or that they are inferred, its raw dataset, how to build
  its loader for a connection, and what shared jobs may do with it, such as
  trim its history. dbt declares the source and its staging in the source's
  folder, with its staging form in the source's `meta`.
- **A declaration lives in its connector's folder.** Ingestion already has
  a folder per connector, such as `shopify/` and `veracore/`, and dbt a
  staging folder per source. Those folders hold the loader and the models
  but not what describes the source, which sits in files shared by every
  source. That moves into the folder:

  | Today, shared by every source | Moves to |
  | --- | --- |
  | The settings form, in `settings_forms.py` | The connector's ingestion folder |
  | Declared or inferred columns, in `declared_columns.py` | The connector's ingestion folder |
  | A definitions module per source, in `defs/` | A loader factory in the connector's ingestion folder |
  | Dataset and staging rules by source name, in `source_data.py` | Fields on the ingestion declaration |
  | The source's field, parse call, lane and block shape, in four client configuration modules | One module per connector in a new `sources/` folder of client configuration |
  | Two gates per source in `dbt_project.yml`, and the staging form | The source's dbt folder, or a check against it where dbt needs the gate in the project file |

  A connector with several sources declares them together in its folder.
- **Shared code derives its lists.** The names of sources and connectors,
  the parser, lanes, block shapes, forms, declared columns, Dagster
  definitions, drop rules and `contract.json` are built by collecting the
  declarations. Shared code holds no list of sources and names no source or
  client.
- **A new property of a source is a field on its declaration.** A feature
  that only some sources support reads that field; it does not start a list
  of its own.
- **Tests hold the packages together.** Where a package cannot read
  another's declarations, a check fails when they disagree: every source
  client configuration declares has an ingestion declaration, and every dbt
  gate and staging form matches the source it names.
- **One rule names a raw dataset.** A source's dataset comes from its name,
  and its connection's where it has one
  ([0069](0069-give-named-connections-to-connectors.md)). Per-source
  variables that rename a dataset are removed.

## Consequences

- Adding a source is its folder in ingestion, its block's declaration in
  client configuration, its staging folder in dbt and its documentation.
  Changing what a source supports is one field, plus its staging models when
  its keys change.
- The Dagster definitions module per source is replaced by one that builds
  every source's definitions from its declaration.
- Shared jobs take a source's behavior from its declaration. History trim
  moves out of the Shopify modules when a second source supports it; until
  then the declaration says which sources do.
- Staging that belongs to one client's connection leaves the toolkit for
  that client's project
  ([0052](0052-keep-a-clients-dbt-project-in-transform.md)).
- Shopify and Loop Returns datasets take the common name, so existing
  clients reload or rename them. The CHANGELOG says how.
- The work lands in steps: the agreement checks first, since they are small
  and stop silent drift; then client configuration; then ingestion; then
  the dbt gates.
