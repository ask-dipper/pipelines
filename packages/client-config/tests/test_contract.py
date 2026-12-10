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
    DEFAULT_REGISTRY,
    LANES,
    SOURCE_NAMES,
    VERSION,
    WAREHOUSES,
    accepted_settings,
)
from tests.test_config import FULL

SNAPSHOT = Path(__file__).parent / "fixtures" / "contract.json"


# FULL lists every source but the Shopify reports.
def _contract_example() -> str:
    daily_audit = '{refresh: hourly, audits: {daily: {at: "04:00"}}}'
    five_min_audit = '{refresh: every_5_minutes, audits: {daily: {at: "04:00"}}}'
    weekly_audit = '{refresh: daily, audits: {weekly: {at: "02:00"}}}'
    base = (
        FULL.replace(
            "schedule: {refresh: every_5_minutes}",
            f"schedule: {five_min_audit}",
        )
        .replace(
            "  loop_returns:\n"
            "    shop_id: gid://shopify/Shop/123\n"
            "    history_start: 2024-06-01\n"
            "    schedule: {refresh: hourly}",
            "  loop_returns:\n"
            "    shop_id: gid://shopify/Shop/123\n"
            "    history_start: 2024-06-01\n"
            f"    schedule: {daily_audit}",
        )
        .replace(
            "  impact_radius: {history_start: 2025-03-01, schedule: {refresh: hourly}}",
            f"  impact_radius: {{history_start: 2025-03-01, schedule: {daily_audit}}}",
        )
    )
    for source in ("klaviyo", "postscript", "rivo", "northbeam"):
        base = base.replace(
            f"  {source}: {{history_start: 2024-06-01, schedule: {{refresh: daily}}}}",
            f"  {source}: {{history_start: 2024-06-01, schedule: {weekly_audit}}}",
        )
    base = (
        base.replace(
            "  shopify_customers:\n"
            "    history_start: 2024-02-01\n"
            "    schedule: {refresh: daily}",
            "  shopify_customers:\n"
            "    history_start: 2024-02-01\n"
            f"    schedule: {daily_audit}",
        )
        .replace(
            "  shopify_discounts:\n"
            "    history_start: 2024-02-01\n"
            "    schedule: {refresh: daily}",
            "  shopify_discounts:\n"
            "    history_start: 2024-02-01\n"
            f"    schedule: {daily_audit}",
        )
        .replace(
            "  tiktok_ads:\n"
            "    history_start: 2024-03-01\n"
            "    schedule: {refresh: daily}",
            "  tiktok_ads:\n"
            "    history_start: 2024-03-01\n"
            f"    schedule: {daily_audit}",
        )
        .replace(
            "  google_ads:\n"
            "    history_start: 2024-03-01\n"
            "    schedule: {refresh: daily}",
            "  google_ads:\n"
            "    history_start: 2024-03-01\n"
            f"    schedule: {daily_audit}",
        )
        .replace(
            "  meta_ads_objects: "
            "{history_start: 2024-03-01, schedule: {refresh: daily}}",
            "  meta_ads_objects: "
            f"{{history_start: 2024-03-01, schedule: {daily_audit}}}",
        )
        .replace(
            "  meta_ads_insights: "
            "{history_start: 2024-03-01, schedule: {refresh: weekly}}",
            "  meta_ads_insights: "
            f"{{history_start: 2024-03-01, schedule: {daily_audit}}}",
        )
        .replace(
            "  meta_ads_hourly: "
            "{history_start: 2024-03-01, schedule: {refresh: daily}}",
            "  meta_ads_hourly: "
            f"{{history_start: 2024-03-01, schedule: {daily_audit}}}",
        )
        .replace(
            "  gorgias: {history_start: 2024-06-01, schedule: {refresh: daily}}",
            f"  gorgias: {{history_start: 2024-06-01, schedule: {daily_audit}}}",
        )
    )
    return (
        base
        + f"""  shopify_sessions:
    schedule: {daily_audit}
    history_start: "2024-01-01"
  shopify_landing_pages:
    schedule: {{refresh: daily}}
    history_start: "2024-01-01"
  shopify_costs:
    schedule: {daily_audit}
    history_start: "2024-01-01"
  shopify_gift_cards:
    schedule: {{refresh: daily}}
    history_start: "2024-01-01"
  shopify_store_credit_summaries:
    schedule: {{refresh: daily}}
    history_start: "2024-01-01"
  shopify_store_credit_transactions:
    schedule: {daily_audit}
    history_start: "2024-01-01"
  shopify_subscriptions:
    schedule: {{refresh: daily}}
    history_start: "2024-01-01"
  shopify_inventory_history:
    schedule: {daily_audit}
    history_start: "2024-01-01"
pipes:
  helpdesk:
    schedule: {{refresh: daily}}
"""
    )


EXAMPLE = _contract_example()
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
    assert settings()["sources.bigquery.<connection>.tables.<table>"] == [
        "window_column",
        "primary_key",
        "prune_deletes",
        "keep_history",
        "schedule",
    ]
    assert settings()["sources.snowflake.<connection>.tables.<table>"] == [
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
        "blocks": DEFAULT_REGISTRY.blocks,
    }
    found = json.dumps(record, indent=2) + "\n"
    if os.environ.get("UPDATE_CONTRACT"):
        _ = SNAPSHOT.write_text(found)
    assert SNAPSHOT.is_file(), "No contract record; see this module's docstring"
    assert json.loads(SNAPSHOT.read_text()) == record
