"""Check that ingestion's shared-staging sources equal dbt's connection sources.

Ingestion records the connection sources whose toolkit staging is shared across
connections in ``packages/ingestion/tests/fixtures/staging_forms.json``.
Transformations records the dbt sources that set ``meta.connections: true`` in
``packages/transformations/tests/fixtures/staging_connections.json``. Each
package's tests keep its record equal to its code. Comparing the two committed
JSON files links ingestion to dbt without importing either package or parsing
YAML.

Run from anywhere: ``python3 scripts/staging_agreement.py [repository root]``.
"""

import json
import sys
from pathlib import Path
from typing import cast

INGESTION_RECORD = Path("packages/ingestion/tests/fixtures/staging_forms.json")
TRANSFORMATIONS_RECORD = Path(
    "packages/transformations/tests/fixtures/staging_connections.json"
)


def _read_list(path: Path, key: str) -> set[str]:
    try:
        raw = cast(object, json.loads(path.read_text()))
    except OSError:
        raise ValueError(f"{path}: staging record is missing") from None
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: expected a JSON object")
    mapping = cast(dict[str, object], raw)
    values = mapping.get(key)
    if not isinstance(values, list):
        raise ValueError(f"{path}: expected a list under {key!r}")
    items: set[str] = set()
    for item in cast(list[object], values):
        if not isinstance(item, str):
            raise ValueError(f"{path}: expected strings under {key!r}")
        items.add(item)
    return items


def compare(ingestion: set[str], dbt: set[str]) -> list[str]:
    """Differences between ingestion shared-staging sources and dbt meta.connections."""
    return [
        *(
            f"{name}: marked shared-staging in ingestion, but no dbt source sets "
            "meta.connections: true"
            for name in sorted(ingestion - dbt)
        ),
        *(
            f"{name}: dbt source sets meta.connections: true, but is not marked "
            "shared-staging in ingestion"
            for name in sorted(dbt - ingestion)
        ),
    ]


def problems(root: Path) -> list[str]:
    ingestion = _read_list(root / INGESTION_RECORD, "shared_staging")
    dbt = _read_list(root / TRANSFORMATIONS_RECORD, "connection_sources")
    return compare(ingestion, dbt)


def main(arguments: list[str]) -> int:
    if len(arguments) > 1:
        _ = sys.stderr.write("Usage: staging_agreement.py [repository root]\n")
        return 2
    root = Path(arguments[0]) if arguments else Path(__file__).parent.parent
    try:
        found = problems(root)
    except ValueError as error:
        _ = sys.stderr.write(f"{error}\n")
        return 1
    if found:
        for line in found:
            _ = sys.stderr.write(f"{line}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
