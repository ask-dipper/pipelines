"""Shopify inventory: every table a snapshot, read whole by each load."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import Metadata, load
from analytics_ingestion.shopify.inventory_source import TABLES, windowed
from tests.duckdb_reads import raw_count, raw_rows
from tests.inventory_fakes import (
    FakeInventoryShop,
    item,
    level,
    location,
    shipment,
    transfer,
)
from tests.no_sleep import no_sleep
from tests.shopify_fakes import SHOP, at
from tests.source_environment import write_settings

WINDOW = (datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 10, 2, tzinfo=UTC))
DATABASE = "state/shopify_inventory/local/shopify_inventory.duckdb"
LEVEL = "gid://shopify/InventoryLevel/1?inventory_item_id=1"


def run(
    root: Path, shop: FakeInventoryShop, tables: list[str] | None = None
) -> Metadata:
    source = windowed(transport=shop, sleeper=no_sleep)
    return load(source, write_settings(root), WINDOW, tables)


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql, *args)


def count(root: Path, table: str) -> int:
    return raw_count(root / DATABASE, f"shopify_inventory_raw.{table}")


def shop() -> FakeInventoryShop:
    return FakeInventoryShop(
        locations=[location(1), location(2, "Store")],
        items=[item(1, codes=3), item(2)],
        levels=[level(1, 1), level(2, 1), level(1, 2, available=4)],
        transfers=[transfer(1, lines=3)],
        shipments=[shipment(1)],
        page_size=2,
        child_size=2,
    )


def test_the_manifest_is_five_snapshot_tables() -> None:
    assert [(t.name, t.primary_key, t.windowed) for t in TABLES] == [
        ("locations", ("shop_id", "location_id"), False),
        ("inventory_items", ("shop_id", "inventory_item_id"), False),
        ("inventory_levels", ("shop_id", "inventory_level_id"), False),
        ("inventory_transfers", ("shop_id", "inventory_transfer_id"), False),
        ("inventory_shipments", ("shop_id", "inventory_shipment_id"), False),
    ]


def test_a_load_keeps_every_record_with_every_child(tmp_path: Path) -> None:
    report = run(tmp_path, shop())

    tables = {
        "locations": 2,
        "inventory_items": 2,
        "inventory_items__country_harmonized_system_codes": 3,
        "inventory_levels": 3,
        "inventory_transfers": 1,
        "inventory_transfers__tags": 1,
        "inventory_transfers__line_items": 3,
        "inventory_transfers__shipments": 1,
        "inventory_shipments": 1,
        "inventory_shipments__line_items": 1,
    }
    assert {table: count(tmp_path, table) for table in tables} == tables
    assert report["inventory_levels_rows"] == 3
    # Every table is a snapshot, so the window is passed through untouched.
    assert report["window_start"] == "2026-10-01T00:00:00+00:00"
    assert query(
        tmp_path,
        "select shop_id, inventory_item_id, location_id, updated_at,"
        " available_quantity, on_hand_quantity, damaged_quantity,"
        " available_updated_at, damaged_updated_at"
        " from shopify_inventory_raw.inventory_levels where inventory_level_id = ?",
        LEVEL,
    ) == [
        (
            SHOP,
            "gid://shopify/InventoryItem/1",
            "gid://shopify/Location/1",
            at("2026-10-01T00:00:00Z"),
            10,
            10,
            0,
            at("2026-10-01T00:00:00Z"),
            None,
        )
    ]
    assert query(
        tmp_path,
        "select variant_id, unit_cost_amount, weight_value, updated_at"
        " from shopify_inventory_raw.inventory_items order by 1",
    )[0] == (
        "gid://shopify/ProductVariant/1",
        Decimal("45.0"),
        Decimal("8.2"),
        at("2026-09-01T00:00:00Z"),
    )
    # Children carry their record's keys.
    assert query(
        tmp_path,
        "select distinct shop_id, inventory_transfer_id"
        " from shopify_inventory_raw.inventory_transfers__line_items",
    ) == [(SHOP, "gid://shopify/InventoryTransfer/1")]


def test_a_later_load_replaces_inventory(tmp_path: Path) -> None:
    source = shop()
    _ = run(tmp_path, source)

    source.levels[0] = level(1, 1, available=7)
    del source.levels[1]
    source.transfers = [transfer(2, lines=1)]
    source.shipments.clear()
    _ = run(tmp_path, source)

    assert query(
        tmp_path,
        "select inventory_level_id, available_quantity"
        " from shopify_inventory_raw.inventory_levels order by 1",
    ) == [
        (LEVEL, 7),
        ("gid://shopify/InventoryLevel/2?inventory_item_id=1", 4),
    ]
    assert query(
        tmp_path,
        "select distinct inventory_transfer_id"
        " from shopify_inventory_raw.inventory_transfers__line_items",
    ) == [("gid://shopify/InventoryTransfer/2",)]
    assert count(tmp_path, "inventory_shipments") == 0
    assert count(tmp_path, "inventory_shipments__line_items") == 0


def test_an_empty_shop_still_has_every_table(tmp_path: Path) -> None:
    report = run(tmp_path, FakeInventoryShop())

    assert report["locations_rows"] == 0
    for table in TABLES:
        assert count(tmp_path, table.name) == 0
        for nested in table.nested:
            assert count(tmp_path, nested) == 0


def test_a_load_of_one_table_reads_only_it(tmp_path: Path) -> None:
    source = shop()

    report = run(tmp_path, source, ["inventory_levels"])

    assert report["inventory_levels_rows"] == 3
    assert "locations_rows" not in report
    assert set(source.calls) == {"locations", "levels"}


def test_a_location_deleted_during_the_read_is_left_out(tmp_path: Path) -> None:
    source = shop()
    source.vanished.add("gid://shopify/Location/2")

    _ = run(tmp_path, source, ["inventory_levels"])

    assert query(
        tmp_path,
        "select distinct location_id from shopify_inventory_raw.inventory_levels",
    ) == [("gid://shopify/Location/1",)]


def test_a_level_that_breaks_the_field_contract_fails_the_load(
    tmp_path: Path,
) -> None:
    source = shop()
    del source.levels[0]["isActive"]

    with pytest.raises(PipelineStepFailed, match="isActive"):
        _ = run(tmp_path, source, ["inventory_levels"])


def test_a_missing_scope_fails_the_load(tmp_path: Path) -> None:
    source = shop()
    source.scopes.remove("read_inventory_transfers")

    with pytest.raises(PipelineStepFailed, match="read_inventory_transfers"):
        _ = run(tmp_path, source)
