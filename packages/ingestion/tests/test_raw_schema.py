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
"""

from __future__ import annotations

import json
import os
import pkgutil
from collections.abc import Mapping
from pathlib import Path

import pytest
from analytics_client_config import SOURCE_NAMES
from dlt.common.schema.typing import TTableSchemaColumns

import analytics_ingestion.shopify
from analytics_ingestion.declared_columns import DECLARED as BY_SOURCE
from analytics_ingestion.declared_columns import INFERRED
from analytics_ingestion.shopify import finance_model, report_model
from tests.shopify_models import CONTRACTS

SNAPSHOTS = Path(__file__).parent / "fixtures" / "raw_schema"
# Each declared source's snapshot, for scripts/raw_columns.py.
SNAPSHOT_INDEX = Path(__file__).parent / "fixtures" / "raw_schema_sources.json"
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
    return {group: schema(tables) for group, tables in groups.items()}


DECLARED: dict[str, Schema] = _grouped()


def test_every_source_is_declared_or_inferred() -> None:
    assert not set(BY_SOURCE) & INFERRED
    assert set(BY_SOURCE) | INFERRED == set(SOURCE_NAMES)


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
        if module.name == "model" or module.name.endswith("_model")
    }
    assert modules == {contract.module for contract in CONTRACTS}
