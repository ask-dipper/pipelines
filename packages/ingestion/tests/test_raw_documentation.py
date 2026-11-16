"""Every raw table and column ingestion writes carries a description.

Descriptions sit beside the declarations they explain. dlt-managed tables and
``_dlt_*`` columns are tool-owned and excluded.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import pytest

from analytics_ingestion.shopify.pipeline import Column
from tests.shopify_models import CONTRACTS, Contract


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


@pytest.mark.parametrize("contract", CONTRACTS, ids=[c.source for c in CONTRACTS])
def test_every_raw_table_and_column_is_described(contract: Contract) -> None:
    assert (
        undocumented(contract.description, contract.table_descriptions, contract.tables)
        == []
    )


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
