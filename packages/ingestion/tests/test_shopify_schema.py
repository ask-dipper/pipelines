"""The committed raw schema snapshot matches the declared Shopify order tables.

A change to a raw table or column shows up as a snapshot diff for review.
Regenerate after a deliberate change with:

    UPDATE_RAW_SCHEMA_SNAPSHOT=1 uv run pytest tests/test_shopify_schema.py
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from analytics_ingestion.shopify.model import (
    BATCH_EVIDENCE_COLUMNS,
    BATCH_EVIDENCE_TABLE,
    NESTED_TABLES,
    ORDER_COLUMNS,
    ROOT_TABLE,
    SOURCE_STATUS_COLUMNS,
    SOURCE_STATUS_TABLE,
)
from analytics_ingestion.shopify.pipeline import column_hints

SNAPSHOT = Path(__file__).parent / "fixtures" / "shopify_raw_schema.json"
Schema = dict[str, dict[str, dict[str, object]]]


def declared_schema() -> Schema:
    tables = {
        ROOT_TABLE: ORDER_COLUMNS,
        SOURCE_STATUS_TABLE: SOURCE_STATUS_COLUMNS,
        BATCH_EVIDENCE_TABLE: BATCH_EVIDENCE_COLUMNS,
        **{
            "__".join((ROOT_TABLE, *path)): cols for path, cols in NESTED_TABLES.items()
        },
    }
    return {
        table: {
            name: {key: value for key, value in hint.items() if key != "name"}
            for name, hint in column_hints(columns).items()
        }
        for table, columns in sorted(tables.items())
    }


def test_raw_schema_matches_the_snapshot() -> None:
    current = declared_schema()
    if os.environ.get("UPDATE_RAW_SCHEMA_SNAPSHOT") == "1":
        _ = SNAPSHOT.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
    assert json.loads(SNAPSHOT.read_text()) == current, (
        "Raw schema changed: review it and rerun with UPDATE_RAW_SCHEMA_SNAPSHOT=1"
    )
