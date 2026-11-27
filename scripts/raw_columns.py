"""Check that dbt sources declare the raw columns ingestion writes.

Ingestion owns raw tables. Its schema snapshots
(``packages/ingestion/tests/fixtures/raw_schema/<source>.json``) list every
column it declares, and a package test keeps them equal to the declarations.
The transformations source-field inventory (``source_fields.json``) lists the
columns each toolkit dbt source declares, and the transformations model checks
keep it equal to the source YAML. Comparing the two committed JSON files links
ingestion to dbt without importing either package or parsing YAML.

For each table a dbt source declares, the column names must equal the names
ingestion declares for that table. dlt's own ``_dlt_*`` columns are ignored.
Ingestion tables no dbt source reads are not checked.

Run from anywhere: ``python3 scripts/raw_columns.py [repository root]``.
"""

import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import cast

INVENTORY = Path(
    "packages/transformations/src/analytics_transformations/source_fields.json"
)
SNAPSHOTS = Path("packages/ingestion/tests/fixtures/raw_schema")
PREFIX = "source.analytics_toolkit."

# dbt source name -> the ingestion snapshot that declares its tables.
COVERED = {
    "meta_ads": "meta_ads",
    "google_ads": "google_ads",
    "google_search_console": "google_search_console",
    "tiktok_ads": "tiktok_ads",
    "klaviyo": "klaviyo",
    "roster": "roster",
    "fairing": "fairing",
    "okendo": "okendo",
    "postscript": "postscript",
    "rivo": "rivo",
    "veracore": "veracore",
    "gorgias": "gorgias",
    "northbeam": "northbeam",
    "shopify_orders": "shopify_orders",
    "shopify_customers": "shopify_customers",
    "loop_return_headers": "loop_returns",
    # One snapshot holds the ShopifyQL reports' tables, one the finance ones.
    "shopify_sessions": "shopify_reports",
    "shopify_landing_pages": "shopify_reports",
    "shopify_costs": "shopify_reports",
    "shopify_gift_cards": "shopify_finance",
    "shopify_store_credit_summaries": "shopify_finance",
    "shopify_store_credit_transactions": "shopify_finance",
    "shopify_subscriptions": "shopify_finance",
    "shopify_inventory_history": "shopify_reports",
    "shopify_products": "shopify_products",
    "shopify_inventory": "shopify_inventory",
    "shopify_discounts": "shopify_discounts",
}
# dbt source name -> why ingestion has no static column declaration for it.
NOT_COVERED = {
    "goodday": "BigQuery tables are copied with the columns read at run time",
}
# dbt tables that read dlt's own tables, which ingestion does not declare.
DLT_TABLES = {("loop_return_headers", "loads")}

Inventory = Mapping[str, Sequence[str]]
Snapshots = Mapping[str, Mapping[str, Sequence[str]]]


def compare(
    inventory: Inventory,
    snapshots: Snapshots,
    covered: Mapping[str, str],
    not_covered: Mapping[str, str],
) -> list[str]:
    """Differences between dbt-declared and ingestion-declared column names."""
    declared: dict[str, dict[str, set[str]]] = {}
    for key, names in inventory.items():
        if not key.startswith(PREFIX):
            raise ValueError(f"{key}: expected a toolkit source id")
        source, table = key.removeprefix(PREFIX).split(".", 1)
        declared.setdefault(source, {})[table] = set(names)
    # A source in both maps is still compared: an excuse must not hide a snapshot.
    problems = [
        f"{source}: mapped to a snapshot and listed as not covered; "
        "remove one in scripts/raw_columns.py"
        for source in sorted(covered.keys() & not_covered.keys())
    ]
    excused = not_covered.keys() - covered.keys()
    for source, tables in sorted(declared.items()):
        if source in excused:
            continue
        if source not in covered:
            problems.append(
                f"{source}: dbt source has no ingestion snapshot; map it in "
                "scripts/raw_columns.py or list it as not covered"
            )
            continue
        snapshot = snapshots.get(covered[source])
        if snapshot is None:
            problems.append(
                f"{source}: ingestion snapshot {covered[source]}.json is missing"
            )
            continue
        for table, names in sorted(tables.items()):
            if (source, table) in DLT_TABLES:
                continue
            if table not in snapshot:
                problems.append(
                    f"{source}.{table}: dbt declares a table ingestion does not write"
                )
                continue
            dbt = {name for name in names if not name.startswith("_dlt_")}
            raw = {name for name in snapshot[table] if not name.startswith("_dlt_")}
            problems.extend(
                f"{source}.{table}.{name}: declared by dbt, not written by ingestion"
                for name in sorted(dbt - raw)
            )
            problems.extend(
                f"{source}.{table}.{name}: written by ingestion, not declared by dbt"
                for name in sorted(raw - dbt)
            )
    return problems


def _read(path: Path) -> dict[str, object]:
    value = cast(object, json.loads(path.read_text()))
    return _object(value, path)


def _object(value: object, path: Path) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError(f"{path}: expected a JSON object")
    return cast(dict[str, object], value)


def _names(value: object, path: Path) -> list[str]:
    if not isinstance(value, list):
        raise ValueError(f"{path}: expected a list of column names")
    items = cast(list[object], value)
    if not all(isinstance(item, str) for item in items):
        raise ValueError(f"{path}: expected a list of column names")
    return cast(list[str], items)


def problems(root: Path) -> list[str]:
    """Compare the committed artifacts under the repository ``root``."""
    path = root / INVENTORY
    inventory = {key: _names(names, path) for key, names in _read(path).items()}
    snapshots: dict[str, dict[str, list[str]]] = {}
    for snapshot in sorted((root / SNAPSHOTS).glob("*.json")):
        tables = _read(snapshot)
        snapshots[snapshot.stem] = {
            table: list(_object(columns, snapshot)) for table, columns in tables.items()
        }
    return compare(inventory, snapshots, COVERED, NOT_COVERED)


def main() -> None:
    if len(sys.argv) > 2:
        print("Usage: raw_columns.py [repository root]", file=sys.stderr)
        sys.exit(2)
    root = Path(sys.argv[1]) if len(sys.argv) == 2 else Path(__file__).parent.parent
    found = problems(root)
    for problem in found:
        print(problem, file=sys.stderr)
    if found:
        print(
            "Raw columns differ between ingestion and dbt sources; change both "
            "sides together (see packages/ingestion/README.md#raw-schema-snapshots)",
            file=sys.stderr,
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
