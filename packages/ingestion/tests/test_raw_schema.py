"""Committed raw schema snapshots match the declared raw tables.

Each source with statically declared columns has one snapshot,
``fixtures/raw_schema/<source>.json``: every table it writes, with each
column's dlt type and nullability. A change to a raw table or column shows up
as a snapshot diff for review. The repository check
``scripts/raw_columns.py`` compares the snapshots' column names with the dbt
source declarations. Regenerate after a deliberate change with:

    UPDATE_RAW_SCHEMA_SNAPSHOT=1 uv run pytest tests/test_raw_schema.py
"""

from __future__ import annotations

import json
import os
import pkgutil
from collections.abc import Sequence
from pathlib import Path

import pytest
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns

import analytics_ingestion.shopify
from analytics_ingestion.google_ads import source as google_ads
from analytics_ingestion.kit.schema import columns, text_columns
from analytics_ingestion.klaviyo.activity import TABLES as KLAVIYO_ACTIVITY
from analytics_ingestion.klaviyo.reports import CAMPAIGN_VALUES
from analytics_ingestion.klaviyo.source import (
    ENTITIES,
    EVIDENCE_COLUMNS,
    EVIDENCE_TABLE,
    SEEN_AT,
)
from analytics_ingestion.klaviyo.source import SOURCE as KLAVIYO
from analytics_ingestion.loop_returns.contract import RETURN_COLUMNS
from analytics_ingestion.loop_returns.dlt_load import (
    RETURNS_TABLE,
    SNAPSHOT_COLUMNS,
    SNAPSHOTS_TABLE,
    SOURCE_NAME,
)
from analytics_ingestion.loop_returns.dlt_load import column_hints as loop_hints
from analytics_ingestion.meta_ads import source as meta_ads
from analytics_ingestion.roster import source as roster
from analytics_ingestion.roster import tables as roster_tables
from analytics_ingestion.shopify.pipeline import column_hints
from analytics_ingestion.tiktok_ads import source as tiktok_ads
from tests.shopify_models import CONTRACTS

SNAPSHOTS = Path(__file__).parent / "fixtures" / "raw_schema"
Schema = dict[str, dict[str, dict[str, object]]]


def schema(tables: dict[str, TTableSchemaColumns]) -> Schema:
    return {
        table: {
            name: {key: value for key, value in hint.items() if key != "name"}
            for name, hint in sorted(hints.items())
        }
        for table, hints in sorted(tables.items())
    }


def named(columns: Sequence[TColumnSchema]) -> TTableSchemaColumns:
    found: TTableSchemaColumns = {}
    for column in columns:
        name = column.get("name")
        assert name is not None
        found[name] = column
    return found


DECLARED: dict[str, Schema] = {
    **{
        contract.source: schema(
            {table: column_hints(columns) for table, columns in contract.tables.items()}
        )
        for contract in CONTRACTS
    },
    SOURCE_NAME: schema(
        {
            RETURNS_TABLE: loop_hints(RETURN_COLUMNS),
            SNAPSHOTS_TABLE: loop_hints(SNAPSHOT_COLUMNS),
        }
    ),
    google_ads.SOURCE: schema(
        {
            name: {**google_ads.CUSTOMER_COLUMN, **google_ads.columns(table)}
            for name, table in {**google_ads.ENTITIES, **google_ads.REPORTS}.items()
        }
    ),
    meta_ads.SOURCE: schema(
        {
            "ad_accounts": columns(meta_ads.ACCOUNT, ("id",)),
            **{
                table: columns(fields, ("id",))
                for table, (_, fields, _, _) in meta_ads.OBJECTS.items()
            },
            "ad_insights": columns(meta_ads.INSIGHT, ("ad_id", "date_start")),
            **{
                f"ad_insights__{name}": columns(meta_ads.ACTION, ("action_type",))
                for name in meta_ads.ACTION_LISTS
            },
        }
    ),
    tiktok_ads.SOURCE: schema(
        {
            **{
                table: text_columns(fields, (tiktok_ads.ENTITY_KEYS[table],))
                for table, fields in tiktok_ads.ENTITY_FIELDS.items()
            },
            "ad_daily_report": text_columns(
                tiktok_ads.REPORT_FIELDS, ("ad_id", "stat_time_day")
            ),
        }
    ),
    roster.SOURCE: schema(
        {
            **{table.name: table.columns() for table in roster_tables.TABLES},
            roster_tables.DELETIONS: roster_tables.DELETION_COLUMNS,
        }
    ),
    KLAVIYO: schema(
        {
            **{entity.table: named(entity.columns(SEEN_AT)) for entity in ENTITIES},
            EVIDENCE_TABLE: named(EVIDENCE_COLUMNS),
            **{
                table.name: named(table.columns)
                for table in (CAMPAIGN_VALUES, *KLAVIYO_ACTIVITY)
            },
        }
    ),
}


@pytest.mark.parametrize("source", sorted(DECLARED))
def test_raw_schema_matches_the_snapshot(source: str) -> None:
    snapshot = SNAPSHOTS / f"{source}.json"
    current = DECLARED[source]
    if os.environ.get("UPDATE_RAW_SCHEMA_SNAPSHOT") == "1":
        _ = snapshot.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
    assert json.loads(snapshot.read_text()) == current, (
        "Raw schema changed: review it and rerun with UPDATE_RAW_SCHEMA_SNAPSHOT=1"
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
