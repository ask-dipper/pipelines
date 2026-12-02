"""Client configurations for tests: dbt runs through analytics-dbt, which reads
the file ``ANALYTICS_CLIENT_CONFIG`` names."""

from pathlib import Path

ROOT = Path(__file__).parents[1]
# The package check's client (scripts/check-python.sh): Shopify orders only.
CHECK_CLIENT = ROOT / "tests" / "client.yaml"
# Every source the dbt project gates.
ALL_SOURCES = ROOT / "tests" / "client-all-sources.yaml"
# Sources whose client.yaml entry requires options.
_OPTIONS = {
    "bigquery": (
        "    exports:\n      project: vendor-project\n      dataset: exports\n"
        "      billing_project: billing-project\n      location: US\n"
        "      history_start: 2024-01-01\n"
        "      tables: {inventory_by_item: {keep_history: true}}\n"
    ),
    "fairing": "    history_start: 2024-01-01\n",
    "google_ads": "    history_start: 2024-01-01\n",
    "google_search_console": "    history_start: 2025-08-01\n",
    "loop_returns": (
        "    shop_id: gid://shopify/Shop/1\n    history_start: 2024-01-01\n"
    ),
    "klaviyo": "    history_start: 2024-01-01\n",
    "meta_ads_breakdowns": "    history_start: 2024-01-01\n",
    "meta_ads_hourly": "    history_start: 2024-01-01\n",
    "meta_ads_insights": "    history_start: 2024-01-01\n",
    "meta_ads_objects": "    history_start: 2024-01-01\n",
    "postscript": "    history_start: 2024-01-01\n",
    "rivo": "    history_start: 2024-01-01\n",
    "roster": "    history_start: 2024-01-01\n",
    "tiktok_ads": "    history_start: 2024-01-01\n",
    # One VeraCore system; tests that need several write their own block.
    "veracore": "    oms:\n      history_start: 2024-01-01\n",
    "gorgias": "    history_start: 2024-01-01\n",
    "northbeam": "    history_start: 2024-01-01\n",
    "shopify_discounts": "    history_start: 2024-01-01\n",
    "shopify_customers": "    history_start: 2024-01-01\n",
    "shopify_orders": "    history_start: 2024-01-01\n",
    **{
        f"shopify_{report}": "    history_start: 2024-01-01\n"
        for report in (
            "costs",
            "gift_cards",
            "inventory_history",
            "landing_pages",
            "sessions",
            "store_credit_summaries",
            "store_credit_transactions",
            "subscriptions",
        )
    },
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
        f"version: 1\nclient: fixture\nreporting_time_zone: {zone}\n"
        f"warehouse: {warehouse}\nsources:\n"
        + "".join(f"  {name}:\n{_OPTIONS.get(name, '')}" for name in sources)
    )
    return {"ANALYTICS_CLIENT_CONFIG": str(path)}
