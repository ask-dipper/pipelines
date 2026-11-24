"""Offline inventory history extraction, using the real pinned GraphQL client."""

import pytest

from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.jsonvalue import JsonObject, as_object
from analytics_ingestion.shopify.reports import report_rows
from tests.test_shopify_reports import DAY, ZONE, Reports, page


def stock(
    item: object = "21", location: object = "31", start: object = "5", end: object = "3"
) -> JsonObject:
    return {
        "inventory_item_id": item,
        "inventory_location_id": location,
        "starting_inventory_units_at_location": start,
        "ending_inventory_units_at_location": end,
    }


def test_inventory_history_keeps_each_items_stock_at_each_location() -> None:
    """Shopify keeps a daily stock snapshot the Admin API has no history of;
    units can go negative, and a missing value stays null, not zero."""
    fake = Reports(
        [page([stock(), stock(location="32", start="-2", end=None), stock("22")])]
    )

    rows = report_rows(fake.client, "inventory_history", DAY, ZONE)

    item = "gid://shopify/InventoryItem/"
    location = "gid://shopify/Location/"
    assert rows == [
        {
            "day": DAY,
            "inventory_item_id": f"{item}21",
            "location_id": f"{location}31",
            "starting_units": 5,
            "ending_units": 3,
        },
        {
            "day": DAY,
            "inventory_item_id": f"{item}21",
            "location_id": f"{location}32",
            "starting_units": -2,
            "ending_units": None,
        },
        {
            "day": DAY,
            "inventory_item_id": f"{item}22",
            "location_id": f"{location}31",
            "starting_units": 5,
            "ending_units": 3,
        },
    ]
    assert as_object(fake.calls[0]["variables"], "variables")["query"] == (
        "FROM inventory_by_location SHOW starting_inventory_units_at_location, "
        "ending_inventory_units_at_location "
        "GROUP BY inventory_item_id, inventory_location_id "
        "SINCE 2026-11-01 UNTIL 2026-11-01 "
        "ORDER BY inventory_item_id ASC, inventory_location_id ASC "
        "LIMIT 5000 OFFSET 0"
    )


def test_inventory_history_reads_every_page() -> None:
    first = [stock(str(number)) for number in range(5000)]
    fake = Reports([page(first), page([stock("5000")])])

    rows = report_rows(fake.client, "inventory_history", DAY, ZONE)

    assert len(rows) == 5001
    query = str(as_object(fake.calls[1]["variables"], "variables")["query"])
    assert query.endswith("LIMIT 5000 OFFSET 5000")


def test_inventory_history_accepts_global_ids() -> None:
    fake = Reports(
        [page([stock("gid://shopify/InventoryItem/21", "gid://shopify/Location/31")])]
    )

    rows = report_rows(fake.client, "inventory_history", DAY, ZONE)

    assert rows[0]["inventory_item_id"] == "gid://shopify/InventoryItem/21"
    assert rows[0]["location_id"] == "gid://shopify/Location/31"


@pytest.mark.parametrize(
    "items",
    [
        [stock(item="gid://shopify/Product/21")],
        [stock(item=21)],
        [stock(location=None)],
        [stock(start="1.5")],
        [stock(end=True)],
        [stock(), stock()],
    ],
    ids=[
        "item-wrong-kind",
        "item-not-text",
        "location-missing",
        "units-not-whole",
        "units-not-a-number",
        "item-location-twice",
    ],
)
def test_inventory_history_that_breaks_the_contract_fails(
    items: list[JsonObject],
) -> None:
    fake = Reports([page(items)])

    with pytest.raises(ShopifyIngestionError):
        _ = report_rows(fake.client, "inventory_history", DAY, ZONE)
