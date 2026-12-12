"""Locations, stock levels, transfers, shipments and their children come
through staging as raw holds them, and Shopify's daily inventory history comes
through as read."""

from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from tests.model_build import Staging, rows
from tests.shopify_catalog_fixtures import Rows, write_tables
from tests.shopify_inventory_fixtures import HISTORY_TABLES, INVENTORY_TABLES

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    # Every inventory model builds with the inventory source.
    "+path:models/staging/shopify_inventory",
    "+stg_shopify_inventory_history__daily_levels",
)
SHOP = "gid://shopify/Shop/1"
ITEM = "gid://shopify/InventoryItem/1"
WAREHOUSE, CLOSED = (f"gid://shopify/Location/{n}" for n in (1, 2))
LEVEL = f"gid://shopify/InventoryLevel/1?inventory_item_id={ITEM}"
TRANSFER = "gid://shopify/InventoryTransfer/1"
SHIPMENT = "gid://shopify/InventoryShipment/1"


def at(hour: int, day: int = 1) -> datetime:
    return datetime(2026, 11, day, hour, tzinfo=UTC)


def utc(hour: int, day: int = 1) -> datetime:
    """A UTC instant as staging stores it, without a zone."""
    return at(hour, day).replace(tzinfo=None)


def record(key: str, value: str, **fields: object) -> dict[str, object]:
    return {"shop_id": SHOP, key: value, "created_at": at(0), **fields}


def child(parent: str, value: str, **fields: object) -> dict[str, object]:
    return {"shop_id": SHOP, parent: value, **fields}


# Raw holds inventory as Shopify has it now, replaced by each load.
INVENTORY: Rows = {
    "locations": [
        record("location_id", WAREHOUSE, updated_at=at(5), name="Main warehouse")
    ],
    "inventory_items": [record("inventory_item_id", ITEM, updated_at=at(6))],
    "inventory_items__country_harmonized_system_codes": [
        child("inventory_item_id", ITEM, position=1, country_code="US")
    ],
    "_dlt_loads": [
        {"load_id": "levels", "inserted_at": at(8), "status": 0},
        {"load_id": "locations", "inserted_at": at(10), "status": 0},
    ],
    "inventory_levels": [
        record(
            "inventory_level_id",
            LEVEL,
            _dlt_load_id="levels",
            updated_at=at(6),
            inventory_item_id=ITEM,
            location_id=WAREHOUSE,
            available_quantity=-2,
            on_hand_quantity=-2,
        ),
        record(
            "inventory_level_id",
            "other-level",
            _dlt_load_id="missing",
            updated_at=at(7),
            inventory_item_id=ITEM,
            location_id=CLOSED,
            available_quantity=0,
        ),
    ],
    "inventory_transfers": [
        record(
            "inventory_transfer_id",
            TRANSFER,
            name="#T1",
            status="IN_PROGRESS",
            origin_location_id=WAREHOUSE,
            total_quantity=3,
            received_quantity=0,
        )
    ],
    "inventory_transfers__tags": [
        child("inventory_transfer_id", TRANSFER, position=0, tag="restock")
    ],
    "inventory_transfers__line_items": [
        child(
            "inventory_transfer_id",
            TRANSFER,
            line_item_id="gid://shopify/InventoryTransferLineItem/1",
            inventory_item_id=ITEM,
            total_quantity=3,
        )
    ],
    "inventory_transfers__shipments": [
        child(
            "inventory_transfer_id",
            TRANSFER,
            position=0,
            inventory_shipment_id=SHIPMENT,
        )
    ],
    "inventory_shipments": [
        record(
            "inventory_shipment_id",
            SHIPMENT,
            status="IN_TRANSIT",
            line_item_total_quantity=3,
        )
    ],
    "inventory_shipments__line_items": [
        child(
            "inventory_shipment_id",
            SHIPMENT,
            line_item_id="gid://shopify/InventoryShipmentLineItem/1",
            inventory_item_id=ITEM,
            quantity=3,
            created_at=at(0),
        )
    ],
}
# The second day was still open when it was read.
HISTORY: Rows = {
    "inventory_history": [
        {
            "shop_id": SHOP,
            "day": date(2026, 11, day),
            "shop_time_zone": "UTC",
            "day_start": at(0, day),
            "day_end": at(0, day + 1),
            "is_day_closed": day == 1,
            "inventory_item_id": ITEM,
            "location_id": WAREHOUSE,
            "starting_units": start,
            "ending_units": end,
        }
        for day, start, end in ((1, 7, 4), (2, 4, -1))
    ],
}


STAGING = Staging(
    ("shopify_inventory", "shopify_inventory_history"), namespace="inventory"
)


def build(root: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Write the raw rows and build both sources; return the database."""
    raw = root / "inventory.duckdb"
    write_tables(raw, "raw_shopify_inventory", INVENTORY_TABLES, INVENTORY)
    write_tables(raw, "raw_shopify_inventory_history", HISTORY_TABLES, HISTORY)
    _ = STAGING.build(monkeypatch, raw)
    return raw


def test_inventory_records_and_their_children_come_through_as_raw_holds_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = build(tmp_path, monkeypatch)

    def staged(sql: str) -> list[tuple[object, ...]]:
        return rows(raw, sql.replace("{schema}", "inventory_staging"))

    assert staged(
        "select location_id, name, updated_at from "
        "{schema}.stg_shopify_inventory__locations"
    ) == [(WAREHOUSE, "Main warehouse", utc(5))]
    # Stock can be negative; staging keeps it as read.
    assert staged(
        "select inventory_item_id, location_id, available_quantity, updated_at, "
        "snapshot_at from {schema}.stg_shopify_inventory__inventory_levels "
        "order by location_id"
    ) == [
        (ITEM, WAREHOUSE, -2, utc(6), utc(8)),
        (ITEM, CLOSED, 0, utc(7), None),
    ]
    assert staged(
        "select country_code, code_position from "
        "{schema}.stg_shopify_inventory__inventory_item_country_codes"
    ) == [("US", 1)]
    assert staged("select status from {schema}.stg_shopify_inventory__transfers") == [
        ("IN_PROGRESS",)
    ]
    assert staged(
        "select tag, tag_position from {schema}.stg_shopify_inventory__transfer_tags"
    ) == [("restock", 0)]
    assert staged(
        "select inventory_item_id, total_quantity from "
        "{schema}.stg_shopify_inventory__transfer_line_items"
    ) == [(ITEM, 3)]
    assert staged(
        "select inventory_transfer_id, inventory_shipment_id from "
        "{schema}.stg_shopify_inventory__transfer_shipments"
    ) == [(TRANSFER, SHIPMENT)]
    assert staged("select status from {schema}.stg_shopify_inventory__shipments") == [
        ("IN_TRANSIT",)
    ]
    assert staged(
        "select quantity from {schema}.stg_shopify_inventory__shipment_line_items"
    ) == [(3,)]


def test_daily_inventory_history_keeps_every_day_as_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = build(tmp_path, monkeypatch)

    # A day still open when read says so; its ending units are partial.
    assert rows(
        raw,
        "select day, location_id, starting_units, ending_units, is_day_closed "
        "from inventory_staging.stg_shopify_inventory_history__daily_levels "
        "order by day",
    ) == [
        (date(2026, 11, 1), WAREHOUSE, 7, 4, True),
        (date(2026, 11, 2), WAREHOUSE, 4, -1, False),
    ]
