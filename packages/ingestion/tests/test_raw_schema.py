"""Committed raw schema snapshots match the declared raw tables.

Each source with statically declared columns
(``analytics_ingestion.declared_columns``) has one snapshot,
``fixtures/raw_schema/<source>.json``, except that the one-table ShopifyQL
report sources share their model's file: every table it writes, with each
column's dlt type and nullability. A change to a raw table or column shows up
as a snapshot diff for review. The repository check
``scripts/raw_columns.py`` compares the snapshots' column names with the dbt
source declarations; it finds each source's file in
``fixtures/raw_schema_sources.json``, which this test also writes. Regenerate
after a deliberate change with:

    UPDATE_RAW_SCHEMA_SNAPSHOT=1 uv run pytest tests/test_raw_schema.py

``fixtures/raw_schema_names.json`` lists, for each source, the raw schema it
writes, then every schema an earlier release wrote. Regenerating keeps the
earlier names. Each supported name needs a declared migration
(ADR 0073), so a release can't rename a raw schema and leave the data a
client already loaded behind under the old name.
"""

from __future__ import annotations

import json
import os
import pkgutil
from collections.abc import Mapping
from pathlib import Path
from typing import cast

import pytest
from analytics_client_config import (
    CONNECTION_SOURCES,
    SOURCE_NAMES,
    raw_dataset_name,
    renames_for_source,
)
from dlt.common.schema.typing import LOADS_TABLE_NAME, TTableSchemaColumns
from dlt.common.schema.utils import loads_table

import analytics_ingestion.shopify
from analytics_ingestion.declared_columns import DECLARED as BY_SOURCE
from analytics_ingestion.registry import default_registry
from analytics_ingestion.shopify import finance_model, report_model
from tests.shopify_models import CONTRACTS

SNAPSHOTS = Path(__file__).parent / "fixtures" / "raw_schema"
# Each declared source's snapshot, for scripts/raw_columns.py.
SNAPSHOT_INDEX = Path(__file__).parent / "fixtures" / "raw_schema_sources.json"
# Each source's raw schema, then the earlier names still supported.
SCHEMA_NAMES = Path(__file__).parent / "fixtures" / "raw_schema_names.json"
# A connection source names its schema after the connection; one stands for all.
CONNECTION = "example"
Schema = dict[str, dict[str, dict[str, object]]]

# The snapshot each source's tables are in: one file per Shopify model, so
# each ShopifyQL report's one-table source shares its model's file.
SNAPSHOT_GROUP = {
    **{f"shopify_{table}": "shopify_reports" for table in report_model.TABLES},
    **{f"shopify_{table}": "shopify_finance" for table in finance_model.TABLES},
}


def schema(tables: Mapping[str, TTableSchemaColumns]) -> Schema:
    return {
        table: {
            name: {key: value for key, value in hint.items() if key != "name"}
            for name, hint in sorted(hints.items())
        }
        for table, hints in sorted(tables.items())
    }


def _grouped() -> dict[str, Schema]:
    groups: dict[str, dict[str, TTableSchemaColumns]] = {}
    for source, tables in BY_SOURCE.items():
        group = groups.setdefault(SNAPSHOT_GROUP.get(source, source), {})
        assert not set(group) & set(tables), f"{source} repeats a table"
        group.update(tables)
    # Inventory staging also reads the loader's completion time.
    columns = loads_table().get("columns")
    assert columns
    groups["shopify_inventory"][LOADS_TABLE_NAME] = columns
    return {group: schema(tables) for group, tables in groups.items()}


DECLARED: dict[str, Schema] = _grouped()


def test_every_source_is_declared_or_inferred() -> None:
    inferred = default_registry().inferred
    assert not set(BY_SOURCE) & inferred
    assert set(BY_SOURCE) | inferred == set(SOURCE_NAMES)


@pytest.mark.parametrize("source", sorted(DECLARED))
def test_raw_schema_matches_the_snapshot(source: str) -> None:
    snapshot = SNAPSHOTS / f"{source}.json"
    current = DECLARED[source]
    if os.environ.get("UPDATE_RAW_SCHEMA_SNAPSHOT") == "1":
        _ = snapshot.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
    assert json.loads(snapshot.read_text()) == current, (
        "Raw schema changed: review it and rerun with UPDATE_RAW_SCHEMA_SNAPSHOT=1"
    )


def test_the_index_names_each_sources_snapshot() -> None:
    current = {source: SNAPSHOT_GROUP.get(source, source) for source in BY_SOURCE}
    if os.environ.get("UPDATE_RAW_SCHEMA_SNAPSHOT") == "1":
        _ = SNAPSHOT_INDEX.write_text(
            json.dumps(current, indent=2, sort_keys=True) + "\n"
        )
    assert json.loads(SNAPSHOT_INDEX.read_text()) == current, (
        "A source's snapshot changed: rerun with UPDATE_RAW_SCHEMA_SNAPSHOT=1"
    )


# ADR 0075 keeps the release record append-only. Only these exact source/name
# pairs were retired with the pre-2.1 migration (#448).
PRE_2_1 = {
    "bigquery.example": "raw_example",
    "google_sheets.example": "raw_example",
    "loop_returns": "loop_return_headers_raw",
    "shopify_costs": "shopify_costs_raw",
    "shopify_customers": "shopify_customers_raw",
    "shopify_discounts": "shopify_discounts_raw",
    "shopify_gift_cards": "shopify_gift_cards_raw",
    "shopify_inventory": "shopify_inventory_raw",
    "shopify_inventory_history": "shopify_inventory_history_raw",
    "shopify_landing_pages": "shopify_landing_pages_raw",
    "shopify_orders": "shopify_orders_raw",
    "shopify_products": "shopify_products_raw",
    "shopify_sessions": "shopify_sessions_raw",
    "shopify_store_credit_summaries": "shopify_store_credit_summaries_raw",
    "shopify_store_credit_transactions": "shopify_store_credit_transactions_raw",
    "shopify_subscriptions": "shopify_subscriptions_raw",
    "snowflake.example": "raw_example",
    "veracore.example": "raw_example",
}


def test_every_supported_raw_schema_is_current_or_migrated() -> None:
    sources = sorted(
        f"{source}.{CONNECTION}" if source in CONNECTION_SOURCES else source
        for source in SOURCE_NAMES
    )
    recorded = cast(dict[str, list[str]], json.loads(SCHEMA_NAMES.read_text()))
    if os.environ.get("UPDATE_RAW_SCHEMA_SNAPSHOT") == "1":
        recorded = {
            source: [
                raw_dataset_name(source),
                *(n for n in recorded.get(source, []) if n != raw_dataset_name(source)),
            ]
            for source in sources
        }
        _ = SCHEMA_NAMES.write_text(json.dumps(recorded, indent=2) + "\n")
    assert {source: names[0] for source, names in recorded.items()} == {
        source: raw_dataset_name(source) for source in sources
    }, "A raw schema's name changed: rerun with UPDATE_RAW_SCHEMA_SNAPSHOT=1"
    left_behind: dict[str, list[str]] = {}
    for source, names in recorded.items():
        earlier = set(names[1:])
        if source in PRE_2_1:
            # Reusing a retired name would invalidate its exemption.
            assert PRE_2_1[source] in earlier, source
            earlier.remove(PRE_2_1[source])
        migrated = {rename.old_schema for rename in renames_for_source(source)}
        if missing := earlier - migrated:
            left_behind[source] = sorted(missing)
    assert not left_behind, (
        "An earlier release wrote these raw schemas and nothing migrates them: "
        f"{left_behind}. Declare each in the source's legacy_raw_schemas "
        "(analytics_client_config), so raw_upgrade moves the data a client "
        "already loaded"
    )


# DuckLake gives every table a virtual row_id column, so a load that writes one
# fails there.
DUCKLAKE_RESERVED = {"row_id"}


@pytest.mark.parametrize("source", sorted(DECLARED))
def test_raw_columns_avoid_ducklake_reserved_names(source: str) -> None:
    clashes = {
        f"{table}.{column}"
        for table, columns in DECLARED[source].items()
        for column in columns
        if column in DUCKLAKE_RESERVED
    }
    assert not clashes


def test_every_snapshot_belongs_to_a_source() -> None:
    assert {path.stem for path in SNAPSHOTS.glob("*.json")} == set(DECLARED)


def test_every_shopify_model_module_has_a_contract() -> None:
    package = analytics_ingestion.shopify
    modules = {
        f"{package.__name__}.{module.name}"
        for module in pkgutil.iter_modules(package.__path__)
        if module.name.endswith("_model")
    }
    assert modules == {contract.module for contract in CONTRACTS}
