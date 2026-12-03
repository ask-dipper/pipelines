"""Every raw table and column ingestion writes carries a description.

Descriptions sit beside the declarations they explain. dlt-managed tables and
``_dlt_*`` columns are tool-owned and excluded.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path

import pytest
from analytics_client_config import CONNECTION_SOURCES, load
from dlt.common.schema.typing import TTableSchemaColumns

from analytics_ingestion.declared_columns import DECLARED
from analytics_ingestion.registry import default_registry
from analytics_ingestion.shopify.pipeline import Column
from tests.shopify_models import CONTRACTS, Contract
from tests.source_environment import write_environment

REGISTRY = default_registry()
NON_SHOPIFY_DECLARED = sorted(
    name for name in DECLARED if REGISTRY.declarations[name].connector != "shopify"
)


def undocumented(
    dataset: str,
    tables: Mapping[str, str],
    declared: Mapping[str, Sequence[Column]],
) -> list[str]:
    problems = [] if dataset.strip() else ["dataset: add a description"]
    problems.extend(
        f"{table}: add a table description"
        for table in sorted(declared.keys() - tables.keys())
    )
    problems.extend(
        f"{table}: describes an undeclared table"
        for table in sorted(tables.keys() - declared.keys())
    )
    for table, description in sorted(tables.items()):
        if not description.strip():
            problems.append(f"{table}: table description is blank")
    for table, columns in sorted(declared.items()):
        problems.extend(
            f"{table}.{column.name}: add a column description"
            for column in columns
            if not column.description.strip()
        )
    return problems


def undocumented_declared(tables: Mapping[str, TTableSchemaColumns]) -> list[str]:
    problems: list[str] = []
    for table, columns in sorted(tables.items()):
        if not columns:
            problems.append(f"{table}: declares no columns")
            continue
        problems.extend(
            f"{table}.{name}: add a column description"
            for name, hint in sorted(columns.items())
            if not name.startswith("_dlt")
            and not str(hint.get("description") or "").strip()
        )
    return problems


@pytest.mark.parametrize("contract", CONTRACTS, ids=[c.source for c in CONTRACTS])
def test_every_raw_table_and_column_is_described(contract: Contract) -> None:
    assert (
        undocumented(contract.description, contract.table_descriptions, contract.tables)
        == []
    )


@pytest.mark.parametrize("source", NON_SHOPIFY_DECLARED)
def test_every_declared_non_shopify_column_is_described(source: str) -> None:
    assert undocumented_declared(DECLARED[source]) == []


def test_every_manifest_table_is_described(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_environment(monkeypatch, tmp_path)
    config = load(env)
    missing: list[str] = []
    for source_name, decl in REGISTRY.declarations.items():
        if source_name in CONNECTION_SOURCES:
            enabled = [
                name
                for name in config.sources.enabled
                if name.startswith(f"{source_name}.")
            ]
            assert enabled, f"No enabled connection fixture for {source_name}"
            connection: str | None = enabled[0].split(".", 1)[1]
        else:
            connection = None
        windowed = decl.loader(config, env, connection)
        missing.extend(
            f"{source_name}.{table.name}"
            for table in windowed.tables
            if not table.description.strip()
        )
    assert missing == []


def test_missing_descriptions_are_reported() -> None:
    declared = {
        "orders": [
            Column("order_id", "text", False, description="Order ID."),
            Column("name", "text", description=" "),
        ],
        "new_table": [Column("id", "text", description="Row ID.")],
    }
    assert undocumented(
        "", {"orders": "Orders.", "gone": "x", "blank": ""}, declared
    ) == [
        "dataset: add a description",
        "new_table: add a table description",
        "blank: describes an undeclared table",
        "gone: describes an undeclared table",
        "blank: table description is blank",
        "orders.name: add a column description",
    ]
    assert undocumented_declared(
        {
            "empty": {},
            "events": {
                "_dlt_id": {"name": "_dlt_id", "data_type": "text"},
                "id": {"name": "id", "data_type": "text", "description": "Row ID."},
                "note": {"name": "note", "data_type": "text", "description": " "},
            },
        }
    ) == [
        "empty: declares no columns",
        "events.note: add a column description",
    ]
