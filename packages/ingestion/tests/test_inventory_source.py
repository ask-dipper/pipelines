"""Inventory source behavior against the offline fake and DuckDB."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest

from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.inventory_source import (
    InventoryRun,
    RunReport,
    build_pipeline,
    load_inventory,
)
from tests.inventory_fakes import (
    FakeInventoryShop,
    inventory_settings,
    item,
    level,
    location,
    shipment,
    transfer,
)
from tests.shopify_fakes import at

END = at("2026-10-01T01:00:00Z")
LEVEL = "gid://shopify/InventoryLevel/1?inventory_item_id=1"


def run(root: Path, shop: FakeInventoryShop, run_id: str = "run-1") -> RunReport:
    return load_inventory(
        inventory_settings(root),
        InventoryRun(run_id, END),
        transport=shop,
        sleeper=lambda _: None,
    )


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    pipeline = build_pipeline(inventory_settings(root))
    with pipeline.sql_client() as client:
        rows = client.execute_sql(sql, *args) or []
    return [tuple(r) for r in rows]


def count(root: Path, table: str) -> int:
    [(found,)] = query(root, f"select count(*) from shopify_inventory_raw.{table}")
    assert isinstance(found, int)
    return found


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


def versions(report: RunReport) -> dict[str, int]:
    return {name: r.versions for name, r in report.entities.items()}


def test_a_sweep_loads_every_entity_with_every_child(tmp_path: Path) -> None:
    report = run(tmp_path, shop())

    assert versions(report) == {
        "locations": 2,
        "inventoryItems": 2,
        "inventoryLevels": 3,
        "inventoryTransfers": 1,
        "inventoryShipments": 1,
    }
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
    assert query(
        tmp_path,
        "select inventory_item_id, location_id, available_quantity,"
        " on_hand_quantity, damaged_quantity, available_updated_at,"
        " damaged_updated_at from shopify_inventory_raw.inventory_levels"
        " where inventory_level_id = ?",
        LEVEL,
    ) == [
        (
            "gid://shopify/InventoryItem/1",
            "gid://shopify/Location/1",
            10,
            10,
            0,
            at("2026-10-01T00:00:00Z"),
            None,
        )
    ]
    assert query(
        tmp_path,
        "select variant_id, unit_cost_amount, weight_value"
        " from shopify_inventory_raw.inventory_items order by 1",
    )[0] == ("gid://shopify/ProductVariant/1", Decimal("45.0"), Decimal("8.2"))
    assert query(
        tmp_path,
        "select entity, completeness, is_full_sweep, records_observed"
        " from shopify_inventory_raw.inventory_batch_evidence order by entity",
    ) == [
        ("inventoryItems", "complete", True, 2),
        ("inventoryLevels", "complete", True, 3),
        ("inventoryShipments", "complete", True, 1),
        ("inventoryTransfers", "complete", True, 1),
        ("locations", "complete", True, 2),
    ]


def test_only_changed_content_adds_a_version(tmp_path: Path) -> None:
    source = shop()
    _ = run(tmp_path, source)

    # Shopify's own times move without a content change; that adds nothing.
    source.levels[1] = level(2, 1, updated="2026-10-01T00:40:00Z")
    source.levels[0] = level(1, 1, available=7, updated="2026-10-01T00:30:00Z")
    report = run(tmp_path, source, "run-2")

    assert versions(report) == {
        "locations": 0,
        "inventoryItems": 0,
        "inventoryLevels": 1,
        "inventoryTransfers": 0,
        "inventoryShipments": 0,
    }
    assert query(
        tmp_path,
        "select available_quantity, _batch_id"
        " from shopify_inventory_raw.inventory_levels"
        " where inventory_level_id = ? order by updated_at",
        LEVEL,
    ) == [(10, "run-1"), (7, "run-2")]


def test_a_transfer_version_keeps_its_own_children(tmp_path: Path) -> None:
    source = shop()
    _ = run(tmp_path, source)

    source.transfers[0] = transfer(1, lines=4, status="TRANSFERRED")
    _ = run(tmp_path, source, "run-2")

    assert query(
        tmp_path,
        "select t.status, count(*) from shopify_inventory_raw.inventory_transfers t"
        " join shopify_inventory_raw.inventory_transfers__line_items l"
        " on l.inventory_transfer_id = t.inventory_transfer_id"
        " and l.inventory_transfer_updated_at = t.updated_at"
        " group by 1 order by 1",
    ) == [("IN_PROGRESS", 3), ("TRANSFERRED", 4)]


def test_a_sweep_shows_deleted_records(tmp_path: Path) -> None:
    source = shop()
    _ = run(tmp_path, source)

    source.levels.pop()
    _ = run(tmp_path, source, "run-2")

    # The rule in inventory_model: not seen by the latest complete sweep.
    assert query(
        tmp_path,
        "select o.inventory_level_id"
        " from shopify_inventory_raw.inventory_level_observations o"
        " where o._observed_at < (select max(e.observed_started_at)"
        " from shopify_inventory_raw.inventory_batch_evidence e"
        " where e.entity = 'inventoryLevels' and e.completeness = 'complete')",
    ) == [("gid://shopify/InventoryLevel/2?inventory_item_id=1",)]


def test_a_broken_level_is_rejected_until_a_sweep_reads_it_whole(
    tmp_path: Path,
) -> None:
    source = shop()
    quantities = source.levels[0]["quantities"]
    assert isinstance(quantities, list)
    source.levels[0] = {**source.levels[0], "quantities": quantities[:-1]}
    report = run(tmp_path, source)

    levels = report.entities["inventoryLevels"]
    assert (levels.records, levels.rejects, levels.open_rejects) == (2, 1, 1)
    assert query(
        tmp_path,
        "select inventory_level_id, error"
        " from shopify_inventory_raw.shopify_inventory_level_rejects",
    ) == [(LEVEL, "contract: Quantities differ from the requested states")]
    assert query(
        tmp_path,
        "select completeness from shopify_inventory_raw.inventory_batch_evidence"
        " where entity = 'inventoryLevels'",
    ) == [("partial",)]

    source.levels[0] = level(1, 1)
    report = run(tmp_path, source, "run-2")

    assert report.entities["inventoryLevels"].open_rejects == 0


def test_a_location_deleted_during_the_read_makes_the_sweep_partial(
    tmp_path: Path,
) -> None:
    source = shop()
    source.vanished.add("gid://shopify/Location/2")
    report = run(tmp_path, source)

    assert report.entities["inventoryLevels"].moved == 1
    assert query(
        tmp_path,
        "select completeness, records_observed"
        " from shopify_inventory_raw.inventory_batch_evidence"
        " where entity = 'inventoryLevels'",
    ) == [("partial", 2)]


def test_a_missing_scope_stops_the_run(tmp_path: Path) -> None:
    source = shop()
    source.scopes.remove("read_inventory_transfers")
    with pytest.raises(SourceError, match="read_inventory_transfers"):
        _ = run(tmp_path, source)
