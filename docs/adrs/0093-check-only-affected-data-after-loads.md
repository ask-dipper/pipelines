# 0093: Check only affected data after loads

Date: 2026-12-14

## Status

Accepted. Amends
[0044](0044-build-a-clients-dbt-project-after-its-loads.md),
[0079](0079-build-only-what-changed-since-the-last-build.md) and
[0086](0086-build-only-the-tables-a-load-affects.md).

## Context

A load of ad spend need not rebuild an orders table. It still ran all the
orders tests, even when that meant reading large files from a bucket again.
Skipping tests of every model left in place would miss a view that shows
new rows. A test can also compare that view with an unchanged table.

## Decision

Only narrow data tests on the same automatic builds that may leave tables in
place under 0086. Use the last successful build's load marks and the current
dbt graph. Select tests downstream of **any** changed or unknown input,
including a source read directly and a view left in place. Include nodes
whose dependencies or tags changed, previously skipped staging, queries
made while rendering, and tests without declared inputs. Let dbt select
project changes and their descendants with `state:modified+`, and select
tests of rebuilt models eagerly in the same `dbt build`.

dbt runs a unit test only with its model. Rebuilding every unit-tested
view would also run all its data tests, even for an unrelated load. Leave
a reusable toolkit view in place when its inputs and unit tests are
unchanged. A new or edited unit test forces its model to build, just as
for tables in 0086. Do not change draft checks.

The first build of a reporting day, a manual build, a build of a commit and
a build without comparable successful state run all applicable data tests.
A failed build cannot become the next build's baseline.

## Consequences

A test comparing orders and ad spend still runs after either load. An
unrelated test need not run. A failed selected test still blocks downstream
models. As with table selection, a clock or a hard-coded table name may
hide a dependency until the next full check. Use `source()` and `ref()`
for data dependencies. Start `dbt_build` manually to check everything now.
