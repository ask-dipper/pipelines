from pathlib import Path

import pytest
from dagster import Definitions

import analytics_ingestion
from analytics_ingestion.definitions import defs

CHECKS = Path(__file__).parent / "client.yaml"


def test_installed_definitions_load(monkeypatch: pytest.MonkeyPatch) -> None:
    """The check configuration registers every source that needs no files."""
    assert "site-packages" in Path(analytics_ingestion.__file__).parts
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", str(CHECKS))
    loaded = defs()
    Definitions.validate_loadable(loaded)
    jobs = {job.name for job in loaded.jobs or []}
    assert {
        "shopify_orders_dlt_load",
        "shopify_customers_dlt_load",
        "shopify_products_dlt_load",
        "shopify_inventory_dlt_load",
        "shopify_sessions_dlt_load",
        "shopify_sessions_history",
        "shopify_landing_pages_dlt_load",
        "shopify_landing_pages_history",
        "shopify_costs_dlt_load",
        "shopify_costs_history",
        "shopify_gift_cards_dlt_load",
        "shopify_gift_cards_history",
        "shopify_store_credit_summaries_dlt_load",
        "shopify_store_credit_summaries_history",
        "shopify_store_credit_transactions_dlt_load",
        "shopify_store_credit_transactions_history",
        "shopify_subscriptions_dlt_load",
        "shopify_subscriptions_history",
        "shopify_inventory_history_dlt_load",
        "shopify_inventory_history_history",
        "shopify_discounts_dlt_load",
        "loop_returns_dlt_snapshot",
    } <= jobs
    assert {schedule.name for schedule in loaded.schedules or []} >= {
        "shopify_orders_dlt_refresh_schedule",
        "shopify_customers_dlt_refresh_schedule",
        "shopify_products_dlt_refresh_schedule",
        "shopify_inventory_dlt_sweep_schedule",
        "shopify_sessions_dlt_refresh_schedule",
        "shopify_landing_pages_dlt_refresh_schedule",
        "shopify_costs_dlt_refresh_schedule",
        "shopify_gift_cards_dlt_refresh_schedule",
        "shopify_store_credit_summaries_dlt_refresh_schedule",
        "shopify_store_credit_transactions_dlt_refresh_schedule",
        "shopify_subscriptions_dlt_refresh_schedule",
        "shopify_inventory_history_dlt_refresh_schedule",
        "shopify_discounts_dlt_refresh_schedule",
    }
