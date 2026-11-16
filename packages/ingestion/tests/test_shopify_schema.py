"""Committed raw schema snapshots match the declared Shopify tables.

Each Shopify source has one snapshot, ``fixtures/raw_schema/<source>.json``:
every table it writes, with each column's dlt type and nullability. A change
to a raw table or column shows up as a snapshot diff for review. Regenerate
after a deliberate change with:

    UPDATE_RAW_SCHEMA_SNAPSHOT=1 uv run pytest tests/test_shopify_schema.py
"""

from __future__ import annotations

import json
import os
import pkgutil
from pathlib import Path

import pytest

import analytics_ingestion.shopify
from analytics_ingestion.shopify.columns import Tables
from analytics_ingestion.shopify.pipeline import column_hints
from tests.shopify_models import CONTRACTS, Contract

SNAPSHOTS = Path(__file__).parent / "fixtures" / "raw_schema"
Schema = dict[str, dict[str, dict[str, object]]]


def declared_schema(tables: Tables) -> Schema:
    return {
        table: {
            name: {key: value for key, value in hint.items() if key != "name"}
            for name, hint in sorted(column_hints(columns).items())
        }
        for table, columns in sorted(tables.items())
    }


@pytest.mark.parametrize("contract", CONTRACTS, ids=[c.source for c in CONTRACTS])
def test_raw_schema_matches_the_snapshot(contract: Contract) -> None:
    snapshot = SNAPSHOTS / f"{contract.source}.json"
    current = declared_schema(contract.tables)
    if os.environ.get("UPDATE_RAW_SCHEMA_SNAPSHOT") == "1":
        _ = snapshot.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
    assert json.loads(snapshot.read_text()) == current, (
        "Raw schema changed: review it and rerun with UPDATE_RAW_SCHEMA_SNAPSHOT=1"
    )


def test_every_snapshot_belongs_to_a_contract() -> None:
    snapshots = {path.stem for path in SNAPSHOTS.glob("*.json")}
    assert snapshots == {contract.source for contract in CONTRACTS}


def test_every_shopify_model_module_has_a_contract() -> None:
    package = analytics_ingestion.shopify
    modules = {
        f"{package.__name__}.{module.name}"
        for module in pkgutil.iter_modules(package.__path__)
        if module.name == "model" or module.name.endswith("_model")
    }
    assert modules == {contract.module for contract in CONTRACTS}
