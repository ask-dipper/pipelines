"""Client configurations for tests: dbt runs through analytics-dbt, which reads
the file ``ANALYTICS_CLIENT_CONFIG`` names."""

from pathlib import Path
from typing import cast

import yaml

ROOT = Path(__file__).parents[1]
# The package check's client (scripts/check-python.sh): Shopify orders only.
CHECK_CLIENT = ROOT / "tests" / "client.yaml"
# Every source the dbt project gates.
ALL_SOURCES = ROOT / "tests" / "client-all-sources.yaml"
# Each source's client.yaml entry, as ALL_SOURCES holds it. BigQuery holds a
# client's own tables, which no toolkit model reads, so it is only here.
_OPTIONS = cast(
    dict[str, object], yaml.safe_load(ALL_SOURCES.read_text())["sources"]
) | {
    "bigquery": {
        "exports": {
            "project": "vendor-project",
            "dataset": "exports",
            "billing_project": "billing-project",
            "location": "US",
            "history_start": "2024-01-01",
            "tables": {"inventory_by_item": {"keep_history": True}},
        }
    }
}


def write_client(
    folder: Path,
    *sources: str,
    zone: str = "America/New_York",
    warehouse: str = "ducklake",
) -> dict[str, str]:
    """Write a client.yaml enabling ``sources``; return the variable naming it."""
    path = folder / "client.yaml"
    folder.mkdir(parents=True, exist_ok=True)
    _ = path.write_text(
        yaml.safe_dump(
            {
                "version": 1,
                "client": "fixture",
                "reporting_time_zone": zone,
                "warehouse": warehouse,
                "sources": {name: _OPTIONS[name] for name in sources},
            }
        )
    )
    return {"ANALYTICS_CLIENT_CONFIG": str(path)}
