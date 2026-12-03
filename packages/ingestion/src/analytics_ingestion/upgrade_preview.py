"""Say what this release's ``raw_upgrade`` would do to a client's raw data,
before the client runs this release (ADR 0075).

A stack on an older release doesn't know the renames and columns a newer one
declares, so the newer release's image answers. Run this module in it, with
the environment and mounts of the client's ingestion service:

    python -m analytics_ingestion.upgrade_preview

It prints one JSON object: each enabled source that has something to
upgrade, with its plan (``source_data.plan_upgrade``). It changes nothing
and exits 2 when any source's upgrade would stop, 0 otherwise. Run it
while no ``raw_upgrade`` run is changing the raw data it reads.
"""

import json
import os
import sys
from collections.abc import Mapping
from dataclasses import asdict

from analytics_client_config import load, renames_for_source

from analytics_ingestion.declared_columns import declared
from analytics_ingestion.source_data import UpgradePlan, plan_upgrade

# The exit status when a source's upgrade would stop.
BLOCKED = 2


def plans(env: Mapping[str, str]) -> dict[str, UpgradePlan]:
    """The plan of each enabled source that has something to upgrade."""
    config = load(env)
    return {
        source: plan_upgrade(env, source)
        for source in config.sources.enabled
        if renames_for_source(source, config) or declared(source) is not None
    }


def main() -> int:
    found = plans(os.environ)
    report = {source: asdict(plan) for source, plan in found.items()}
    _ = sys.stdout.write(json.dumps(report, indent=2, sort_keys=True) + "\n")
    return BLOCKED if any(plan.blocked for plan in found.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
