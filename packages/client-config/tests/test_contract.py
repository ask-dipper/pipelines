"""What users of the toolkit may rely on in ``client.yaml``: every setting it
accepts, by the mapping that holds it.

``tests/fixtures/contract.json`` is the reviewed record. The repository's
``contract.json`` is built from it and from the other packages' records
(``scripts/contract.py``). After a deliberate change, review the diff and
regenerate with::

    UPDATE_CONTRACT=1 uv run pytest tests/test_contract.py
"""

import json
import os
import re
from pathlib import Path

from analytics_client_config import (
    CADENCES,
    CONFIG_VARIABLE,
    CONNECTION_SOURCES,
    CONNECTORS,
    DEFAULT_PATH,
    LANES,
    SOURCE_NAMES,
    VERSION,
    WAREHOUSES,
    accepted_settings,
)
from analytics_client_config.blocks import BLOCKS
from tests.test_config import FULL

SNAPSHOT = Path(__file__).parent / "fixtures" / "contract.json"
# FULL lists every source but the Shopify reports.
EXAMPLE = (
    FULL
    + """  shopify_sessions:
    schedule: {refresh: hourly}
    history_start: "2024-01-01"
  shopify_landing_pages:
    schedule: {refresh: daily}
    history_start: "2024-01-01"
  shopify_costs:
    schedule: {refresh: hourly}
    history_start: "2024-01-01"
  shopify_gift_cards:
    schedule: {refresh: daily}
    history_start: "2024-01-01"
  shopify_store_credit_summaries:
    schedule: {refresh: daily}
    history_start: "2024-01-01"
  shopify_store_credit_transactions:
    schedule: {refresh: hourly}
    history_start: "2024-01-01"
  shopify_subscriptions:
    schedule: {refresh: daily}
    history_start: "2024-01-01"
  shopify_inventory_history:
    schedule: {refresh: daily}
    history_start: "2024-01-01"
pipes:
  helpdesk:
    schedule: {refresh: daily}
"""
)
# The example's own names stand for any a client chooses.
NAMES = (
    (re.compile(r"^pipes\.[^.]+"), "pipes.<pipe>"),
    (
        re.compile(rf"^sources\.({'|'.join(CONNECTION_SOURCES)})\.[^.]+"),
        r"sources.\1.<connection>",
    ),
    (re.compile(r"\.tables\.[^.]+"), ".tables.<table>"),
    (re.compile(r"\[\d+\]"), "[]"),
)


def settings() -> dict[str, list[str]]:
    """Each mapping's settings, with the example's names made general."""
    found: dict[str, list[str]] = {}
    for path, allowed in accepted_settings(EXAMPLE).items():
        for pattern, general in NAMES:
            path = pattern.sub(general, path)
        merged = found.setdefault(path, [])
        merged += [key for key in allowed if key not in merged]
    return dict(sorted(found.items()))


def test_the_example_reaches_every_source() -> None:
    found = settings()

    assert found["sources"] == list(SOURCE_NAMES)
    assert {name for name in SOURCE_NAMES if name not in CONNECTION_SOURCES} <= {
        path.removeprefix("sources.") for path in found
    }


def test_a_table_accepts_the_settings_of_a_windowed_table() -> None:
    for source in ("bigquery", "snowflake"):
        table = settings()[f"sources.{source}.<connection>.tables.<table>"]

        assert table == [
            "window_column",
            "primary_key",
            "prune_deletes",
            "keep_history",
        ]


def test_the_contract_record_matches_the_code() -> None:
    record = {
        "version": VERSION,
        "path": {"variable": CONFIG_VARIABLE, "default": str(DEFAULT_PATH)},
        "warehouses": list(WAREHOUSES),
        "cadences": list(CADENCES),
        "lanes": dict(sorted(LANES.items())),
        "connectors": dict(sorted(CONNECTORS.items())),
        "settings": settings(),
        "blocks": BLOCKS,
    }
    found = json.dumps(record, indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = SNAPSHOT.write_text(found)
    assert SNAPSHOT.is_file(), "No contract record; see this module's docstring"
    assert json.loads(SNAPSHOT.read_text()) == record
