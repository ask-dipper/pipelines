"""Build each Dagster instance file from ``deploy/dagster/instance.yaml``.

There is one instance per kind of warehouse (ADR 0060), and they differ only in
how many runs may open the warehouse at once. ``INSTANCES`` holds that number;
everything else is written once, in the template. Each instance also admits
one rules check beside those runs, which opens no warehouse.

``python3 scripts/dagster_instances.py`` fails when an instance file differs
from the template; ``--write`` rewrites them.
"""

import sys
from pathlib import Path
from string import Template

from generated import main

TEMPLATE = "deploy/dagster/instance.yaml"
# Instance folder: who it serves, and the runs that open the warehouse at once.
# A DuckDB target's runs share working DuckDB files, so one. DuckLake,
# MotherDuck and Snowflake take four, so loads of different sources, a build
# and a check of a draft run together (ADR 0057, ADR 0059, ADR 0096).
INSTANCES = {
    "duckdb": ("a DuckDB target", 1),
    "concurrent-writers": ("DuckLake, MotherDuck and Snowflake targets", 4),
}


def build(root: Path) -> dict[str, str]:
    template = Template((root / TEMPLATE).read_text())
    return {
        f"deploy/dagster/instances/{name}/dagster.yaml": template.substitute(
            target=target, warehouse_runs=warehouse_runs, runs=warehouse_runs + 1
        )
        for name, (target, warehouse_runs) in INSTANCES.items()
    }


if __name__ == "__main__":
    sys.exit(main("dagster_instances.py", build, sys.argv[1:]))
