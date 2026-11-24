"""Locations, stock levels, transfers, shipments and their children come
through staging at their current version, and Shopify's daily inventory
history comes through as read."""

from datetime import UTC, date, datetime
from pathlib import Path

import pytest

from tests.model_build import build_sources, rows
from tests.shopify_catalog_fixtures import Rows, write_tables
from tests.shopify_inventory_fixtures import HISTORY_TABLES, INVENTORY_TABLES

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_shopify_inventory__locations",
    "+stg_shopify_inventory__inventory_levels",
    "+stg_shopify_inventory__inventory_item_country_codes",
    "+stg_shopify_inventory__transfer_line_items",
    "+stg_shopify_inventory__transfer_tags",
    "+stg_shopify_inventory__transfer_shipments",
    "+stg_shopify_inventory__shipment_line_items",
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


def version(
    key: str, record: str, updated: datetime, **fields: object
) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        key: record,
        "updated_at": updated,
        "created_at": at(0),
        "_observed_at": updated,
        "_batch_id": "run",
        "_extraction_kind": "sweep",
        "_extraction_revision": 1,
        "_query_version": "q",
        "_api_version": "2026-10",
        "content_hash": "hash",
        **fields,
    }


def seen(key: str, record: str, updated: datetime, last: datetime) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        key: record,
        "updated_at": updated,
        "content_hash": "hash",
        "_observed_at": last,
        "_batch_id": "run",
        "_extraction_kind": "sweep",
    }


def sweep(entity: str) -> dict[str, object]:
    return {
        "shop_id": SHOP,
        "batch_id": f"sweep-{entity}",
        "entity": entity,
        "kind": "sweep",
        "is_full_sweep": True,
        "completeness": "complete",
        "observed_started_at": at(8, 2),
        "window_start": at(0),
        "window_end": at(8, 2),
    }


def child(
    parent: str, record: str, updated: datetime, **fields: object
) -> dict[str, object]:
    """A child row of the ``parent`` version read at ``updated``."""
    version_column = f"{parent.removesuffix('_id')}_updated_at"
    return {"shop_id": SHOP, parent: record, version_column: updated, **fields}


# Each record has an old version and a current one, read by the last complete
# sweep; the closed location was last read before that sweep.
INVENTORY: Rows = {
    "locations": [
        version("location_id", WAREHOUSE, at(1), name="Warehouse"),
        version("location_id", WAREHOUSE, at(5), name="Main warehouse"),
        version("location_id", CLOSED, at(1), name="Closed"),
    ],
    "location_observations": [
        seen("location_id", WAREHOUSE, at(5), at(9, 2)),
        seen("location_id", CLOSED, at(1), at(3)),
    ],
    "inventory_items": [
        version("inventory_item_id", ITEM, at(1), shopify_updated_at=at(1)),
        version("inventory_item_id", ITEM, at(6), shopify_updated_at=at(6)),
    ],
    "inventory_item_observations": [seen("inventory_item_id", ITEM, at(6), at(9, 2))],
    "inventory_items__country_harmonized_system_codes": [
        child("inventory_item_id", ITEM, at(1), position=1, country_code="CA"),
        child("inventory_item_id", ITEM, at(6), position=1, country_code="US"),
    ],
    "inventory_levels": [
        version(
            "inventory_level_id",
            LEVEL,
            updated,
            inventory_item_id=ITEM,
            location_id=WAREHOUSE,
            available_quantity=available,
            on_hand_quantity=available,
        )
        for updated, available in ((at(1), 7), (at(6), -2))
    ],
    "inventory_level_observations": [
        seen("inventory_level_id", LEVEL, at(6), at(9, 2))
    ],
    "inventory_transfers": [
        version(
            "inventory_transfer_id",
            TRANSFER,
            updated,
            name="#T1",
            status=status,
            origin_location_id=WAREHOUSE,
            total_quantity=3,
            received_quantity=0,
        )
        for updated, status in ((at(1), "DRAFT"), (at(6), "IN_PROGRESS"))
    ],
    "inventory_transfer_observations": [
        seen("inventory_transfer_id", TRANSFER, at(6), at(9, 2))
    ],
    "inventory_transfers__tags": [
        child("inventory_transfer_id", TRANSFER, at(1), position=0, tag="old"),
        child("inventory_transfer_id", TRANSFER, at(6), position=0, tag="restock"),
    ],
    "inventory_transfers__line_items": [
        child(
            "inventory_transfer_id",
            TRANSFER,
            updated,
            line_item_id="gid://shopify/InventoryTransferLineItem/1",
            inventory_item_id=ITEM,
            total_quantity=quantity,
        )
        for updated, quantity in ((at(1), 2), (at(6), 3))
    ],
    "inventory_transfers__shipments": [
        child(
            "inventory_transfer_id",
            TRANSFER,
            at(6),
            position=0,
            inventory_shipment_id=SHIPMENT,
        )
    ],
    "inventory_shipments": [
        version(
            "inventory_shipment_id",
            SHIPMENT,
            updated,
            status=status,
            line_item_total_quantity=3,
        )
        for updated, status in ((at(2), "DRAFT"), (at(7), "IN_TRANSIT"))
    ],
    "inventory_shipment_observations": [
        seen("inventory_shipment_id", SHIPMENT, at(7), at(9, 2))
    ],
    "inventory_shipments__line_items": [
        child(
            "inventory_shipment_id",
            SHIPMENT,
            updated,
            line_item_id="gid://shopify/InventoryShipmentLineItem/1",
            inventory_item_id=ITEM,
            quantity=quantity,
        )
        for updated, quantity in ((at(2), 1), (at(7), 3))
    ],
    "inventory_batch_evidence": [
        sweep(entity)
        for entity in (
            "locations",
            "inventoryItems",
            "inventoryLevels",
            "inventoryTransfers",
            "inventoryShipments",
        )
    ],
}
METADATA = {
    "shop_id": SHOP,
    "_run_id": "run-1",
    "_observed_at": at(9, 2),
    "_api_version": "2026-10",
    "_extraction_revision": 1,
}
# The second day's load record has not loaded yet.
HISTORY: Rows = {
    "inventory_history": [
        METADATA
        | {
            "day": date(2026, 11, day),
            "inventory_item_id": ITEM,
            "location_id": WAREHOUSE,
            "starting_units": start,
            "ending_units": end,
        }
        for day, start, end in ((1, 7, 4), (2, 4, -1))
    ],
    "inventory_history_report_days": [
        {
            "shop_id": SHOP,
            "day": date(2026, 11, 1),
            "run_id": "run-1",
            "shop_time_zone": "UTC",
            "window_start": at(0),
            "window_end": at(0, 2),
            "observed_at": at(9, 2),
            "is_closed": True,
            "rows_loaded": 1,
            "api_version": "2026-10",
            "extraction_revision": 1,
        }
    ],
}


def build(root: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Build both sources through the model gates: the manifest checks, every
    test, and declared column types against the built ones."""
    raw = root / "inventory.duckdb"
    write_tables(raw, "raw_inventory", INVENTORY_TABLES, INVENTORY)
    write_tables(raw, "raw_history", HISTORY_TABLES, HISTORY)
    _ = build_sources(
        monkeypatch,
        raw,
        "shopify_inventory",
        "shopify_inventory_history",
        namespace="inventory",
        datasets={
            "SHOPIFY_INVENTORY_DATASET": "raw_inventory",
            "SHOPIFY_INVENTORY_HISTORY_DATASET": "raw_history",
        },
    )
    return raw


def test_inventory_records_and_their_children_are_at_their_current_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = build(tmp_path, monkeypatch)

    def staged(sql: str) -> list[tuple[object, ...]]:
        return rows(raw, sql.replace("{schema}", "inventory_staging"))

    # The closed location is left out; raw keeps it.
    assert staged(
        "select location_id, name, updated_at from "
        "{schema}.stg_shopify_inventory__locations"
    ) == [(WAREHOUSE, "Main warehouse", utc(5))]
    # Stock can be negative; staging keeps it as read.
    assert staged(
        "select inventory_item_id, location_id, available_quantity, "
        "source_last_observed_at from {schema}.stg_shopify_inventory__inventory_levels"
    ) == [(ITEM, WAREHOUSE, -2, utc(9, 2))]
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

    # A day without a load record yet is not called closed or open.
    assert rows(
        raw,
        "select day, location_id, starting_units, ending_units, is_day_closed "
        "from inventory_staging.stg_shopify_inventory_history__daily_levels "
        "order by day",
    ) == [
        (date(2026, 11, 1), WAREHOUSE, 7, 4, True),
        (date(2026, 11, 2), WAREHOUSE, 4, -1, None),
    ]
