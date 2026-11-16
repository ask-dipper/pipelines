"""What every Shopify load source's Dagster definitions share."""

from collections.abc import Callable
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.defs import (
    shopify_customers,
    shopify_discounts,
    shopify_inventory,
    shopify_orders,
    shopify_products,
)
from tests.client_files import listing
from tests.dagster_runs import (
    WINDOW,
    Build,
    assert_fails_without_retry,
    launch,
    listed,
)

type Schedules = Callable[[ClientConfig], list[dg.ScheduleDefinition]]

NAIVE_END = {"end": "2026-10-01T01:00:00"}
FRACTIONAL_START = {"start": "2026-10-01T00:00:00.5+00:00"}

# Each load source by its client.yaml name: how it builds, how it schedules and
# the resource its job needs. A bad run fails before the resource loads.
BY_SOURCE: dict[str, tuple[Build, Schedules, object]] = {
    shopify_orders.SPEC.source: (
        shopify_orders.build_definitions,
        shopify_orders.SPEC.schedules,
        shopify_orders.ShopifyOrdersDltResource(),
    ),
    shopify_customers.SPEC.source: (
        shopify_customers.build_definitions,
        shopify_customers.SPEC.schedules,
        shopify_customers.ShopifyCustomersDltResource(),
    ),
    shopify_products.SPEC.source: (
        shopify_products.build_definitions,
        shopify_products.SPEC.schedules,
        shopify_products.ShopifyProductsDltResource(),
    ),
    shopify_discounts.SPEC.source: (
        shopify_discounts.build_definitions,
        shopify_discounts.SPEC.schedules,
        shopify_discounts.ShopifyDiscountsDltResource(),
    ),
    shopify_inventory.SPEC.source: (
        shopify_inventory.build_definitions,
        shopify_inventory.SPEC.schedules,
        shopify_inventory.ShopifyInventoryDltResource(),
    ),
}

# (source, the run's config, the word its failure names). Orders reads with
# workers, so its valid config carries them.
BAD_CONFIG: list[tuple[str, dict[str, object], str]] = [
    # Reloading by creation date is the weekly history job's.
    ("shopify_orders", {**WINDOW, "kind": "reextract", "workers": 2}, "kind"),
    (
        "shopify_orders",
        {**WINDOW, "kind": "lookback", "workers": 2, **NAIVE_END},
        "UTC offset",
    ),
    (
        "shopify_orders",
        {**WINDOW, "kind": "lookback", "workers": 2, **FRACTIONAL_START},
        "whole seconds",
    ),
    ("shopify_customers", {**WINDOW, "kind": "backfill"}, "kind"),
    ("shopify_customers", {**WINDOW, **NAIVE_END}, "UTC offset"),
    ("shopify_customers", {**WINDOW, **FRACTIONAL_START}, "whole seconds"),
    ("shopify_products", {**WINDOW, "kind": "lookback"}, "kind"),
    # Only orders read with concurrent workers.
    ("shopify_products", {**WINDOW, "workers": 2}, "workers"),
    ("shopify_discounts", {**WINDOW, "kind": "lookback"}, "kind"),
    ("shopify_inventory", {**WINDOW, "kind": "refresh"}, "kind"),
]


@pytest.mark.parametrize(
    ("source", "config", "message"),
    BAD_CONFIG,
    ids=[
        f"{source}-{message}-{n}" for n, (source, _, message) in enumerate(BAD_CONFIG)
    ],
)
def test_bad_config_fails_without_retries(
    source: str, config: dict[str, object], message: str
) -> None:
    build, _, resource = BY_SOURCE[source]

    result = launch(
        build(listed(source)), f"{source}_dlt_load", {source: resource}, config
    )

    assert_fails_without_retry(result, message)


@pytest.mark.parametrize("source", list(BY_SOURCE))
def test_schedules_are_off_without_a_schedule_block(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str
) -> None:
    _, schedules, _ = BY_SOURCE[source]
    assert schedules(listing(monkeypatch, tmp_path, source)) == []
