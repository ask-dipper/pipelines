"""Client configurations for tests: dbt runs through analytics-dbt, which reads
the file ``ANALYTICS_CLIENT_CONFIG`` names."""

import json
from pathlib import Path
from typing import cast

import yaml
from analytics_client_config import SAMPLE_SOURCES

ROOT = Path(__file__).parents[1]
# The package check's client (scripts/check-python.sh): Shopify orders only.
CHECK_CLIENT = ROOT / "tests" / "client.yaml"
# Every source, from each declaration's sample block. The package check parses
# with this file (scripts/check-python.sh), so it is committed;
# tests/test_client_files.py keeps it equal to the samples.
ALL_SOURCES = ROOT / "tests" / "client-all-sources.yaml"
# Each source's sample block, copied so that YAML writes every block in full:
# the declarations share one mapping between the sources with only a first day.
_SOURCES = cast(dict[str, object], json.loads(json.dumps(SAMPLE_SOURCES)))


def all_sources() -> str:
    """What ALL_SOURCES holds."""
    return (
        "# Every source enabled, so the manifest checks and test selection see every\n"
        "# model (scripts/check-python.sh, tests/dbt_selection.py). Built from the\n"
        "# sample block of each source declaration in client-config; rewrite it with\n"
        "# UPDATE_ALL_SOURCES=1 uv run pytest tests/test_client_files.py\n"
        + yaml.safe_dump(
            {
                "version": 1,
                "client": "check-all-sources",
                "reporting_time_zone": "America/New_York",
                "warehouse": "ducklake",
                "sources": _SOURCES,
            },
            sort_keys=False,
        )
    )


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
                "sources": {name: _SOURCES[name] for name in sources},
            }
        )
    )
    return {"ANALYTICS_CLIENT_CONFIG": str(path)}
