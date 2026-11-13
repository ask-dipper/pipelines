"""Parse complete inventory nodes into raw rows.

A node reaches the parser with every nested connection already read to its
last page and replaced by the list of its nodes. ``read_at`` is the version
key: the instant the run read the node's page. A selected field
must be present, so a missing value raises ``ContractError``.
"""

from __future__ import annotations

import re
from datetime import datetime

from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.inventory_queries import QUANTITY_NAMES
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    objects,
    optional_bool,
    optional_instant,
    optional_object,
    optional_ref,
    optional_str,
    required_bool,
    required_instant,
    required_int,
    required_str,
)
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.product_parse import (
    money_amount,
    money_currency,
    number_value,
    tag_rows,
)

_LEVEL_ID = re.compile(r"gid://shopify/InventoryLevel/\d+\?inventory_item_id=\d+")


_ADDRESS_FIELDS = {
    "address1": "address1",
    "address2": "address2",
    "city": "city",
    "province": "province",
    "provinceCode": "province_code",
    "country": "country",
    "countryCode": "country_code",
    "zip": "zip",
    "phone": "phone",
}


def _address(node: JsonObject | None, prefix: str = "") -> Row:
    """The address of a location or snapshot; all null when ``node`` is."""
    address = None if node is None else as_object(node.get("address"), "address")
    row: Row = {
        f"{prefix}{column}": None if address is None else optional_str(address, field)
        for field, column in _ADDRESS_FIELDS.items()
    }
    for field in ("latitude", "longitude"):
        row[f"{prefix}{field}"] = (
            None if address is None else number_value(address, field)
        )
    return row


def parse_location(shop_id: str, node: JsonObject, read_at: datetime) -> Row:
    service = optional_object(node, "fulfillmentService")
    pickup = optional_object(node, "localPickupSettingsV2")
    return {
        "shop_id": shop_id,
        "location_id": gid(node.get("id"), "Location", "location.id"),
        "updated_at": read_at,
        "shopify_updated_at": required_instant(node, "updatedAt"),
        "legacy_id": optional_str(node, "legacyResourceId"),
        "name": required_str(node, "name"),
        "is_active": required_bool(node, "isActive"),
        "address_verified": optional_bool(node, "addressVerified"),
        "created_at": required_instant(node, "createdAt"),
        "deactivated_at": optional_str(node, "deactivatedAt"),
        "fulfills_online_orders": optional_bool(node, "fulfillsOnlineOrders"),
        "is_fulfillment_service": optional_bool(node, "isFulfillmentService"),
        "ships_inventory": optional_bool(node, "shipsInventory"),
        "fulfillment_service_id": None
        if service is None
        else required_str(service, "id"),
        "fulfillment_service_handle": (
            None if service is None else optional_str(service, "handle")
        ),
        "fulfillment_service_name": (
            None if service is None else optional_str(service, "serviceName")
        ),
        **_address(node),
        "local_pickup_instructions": (
            None if pickup is None else optional_str(pickup, "instructions")
        ),
        "local_pickup_time": None
        if pickup is None
        else optional_str(pickup, "pickupTime"),
    }


def parse_item(shop_id: str, node: JsonObject, read_at: datetime) -> Row:
    item_id = gid(node.get("id"), "InventoryItem", "inventoryItem.id")
    variants = as_object(node.get("variants"), "variants")
    if as_object(variants.get("pageInfo"), "variants").get("hasNextPage") is True:
        raise ContractError("Inventory item stocks more than one variant")
    [variant_id] = [
        gid(v.get("id"), "ProductVariant", "variant.id")
        for v in objects(variants.get("nodes"), "variants")
    ] or [None]
    measurement = optional_object(node, "measurement")
    weight = None if measurement is None else optional_object(measurement, "weight")
    keys: Row = {
        "shop_id": shop_id,
        "inventory_item_id": item_id,
        "inventory_item_updated_at": read_at,
    }
    return {
        "shop_id": shop_id,
        "inventory_item_id": item_id,
        "updated_at": read_at,
        "shopify_updated_at": required_instant(node, "updatedAt"),
        "legacy_id": optional_str(node, "legacyResourceId"),
        "variant_id": variant_id,
        "sku": optional_str(node, "sku"),
        "tracked": required_bool(node, "tracked"),
        "requires_shipping": required_bool(node, "requiresShipping"),
        "unit_cost_amount": money_amount(node, "unitCost"),
        "unit_cost_currency_code": money_currency(node, "unitCost"),
        "country_code_of_origin": optional_str(node, "countryCodeOfOrigin"),
        "province_code_of_origin": optional_str(node, "provinceCodeOfOrigin"),
        "harmonized_system_code": optional_str(node, "harmonizedSystemCode"),
        "weight_value": None if weight is None else number_value(weight, "value"),
        "weight_unit": None if weight is None else required_str(weight, "unit"),
        "created_at": required_instant(node, "createdAt"),
        "country_harmonized_system_codes": [
            {
                **keys,
                "position": index,
                "country_code": required_str(code, "countryCode"),
                "harmonized_system_code": required_str(code, "harmonizedSystemCode"),
            }
            for index, code in enumerate(
                objects(
                    node.get("countryHarmonizedSystemCodes"),
                    "countryHarmonizedSystemCodes",
                )
            )
        ],
    }


def parse_level(shop_id: str, node: JsonObject, read_at: datetime) -> Row:
    level_id = required_str(node, "id")
    if not _LEVEL_ID.fullmatch(level_id):
        raise ContractError("Expected InventoryLevel ID: inventoryLevel.id")
    found: dict[str, JsonObject] = {}
    for quantity in objects(node.get("quantities"), "quantities"):
        name = required_str(quantity, "name")
        if name in found:
            raise ContractError(f"Repeated quantity: {name}")
        found[name] = quantity
    if set(found) != set(QUANTITY_NAMES):
        raise ContractError("Quantities differ from the requested states")
    row: Row = {
        "shop_id": shop_id,
        "inventory_level_id": level_id,
        "updated_at": read_at,
        "shopify_updated_at": required_instant(node, "updatedAt"),
        "inventory_item_id": gid(
            as_object(node.get("item"), "item").get("id"), "InventoryItem", "item.id"
        ),
        "location_id": gid(
            as_object(node.get("location"), "location").get("id"),
            "Location",
            "location.id",
        ),
        "is_active": required_bool(node, "isActive"),
        "created_at": required_instant(node, "createdAt"),
    }
    for name in QUANTITY_NAMES:
        row[f"{name}_quantity"] = required_int(found[name], "quantity")
        row[f"{name}_updated_at"] = optional_instant(found[name], "updatedAt")
    return row


def _snapshot(node: JsonObject, end: str) -> Row:
    snapshot = optional_object(node, end)
    return {
        f"{end}_name": None if snapshot is None else required_str(snapshot, "name"),
        f"{end}_location_id": (
            None if snapshot is None else optional_ref(snapshot, "location", "Location")
        ),
        f"{end}_snapshotted_at": (
            None if snapshot is None else required_instant(snapshot, "snapshottedAt")
        ),
        **_address(snapshot, f"{end}_"),
    }


def parse_transfer(shop_id: str, node: JsonObject, read_at: datetime) -> Row:
    transfer_id = gid(node.get("id"), "InventoryTransfer", "transfer.id")
    keys: Row = {
        "shop_id": shop_id,
        "inventory_transfer_id": transfer_id,
        "inventory_transfer_updated_at": read_at,
    }
    return {
        "shop_id": shop_id,
        "inventory_transfer_id": transfer_id,
        "updated_at": read_at,
        "name": required_str(node, "name"),
        "reference_name": optional_str(node, "referenceName"),
        "status": required_str(node, "status"),
        "note": optional_str(node, "note"),
        "has_timeline_comment": required_bool(node, "hasTimelineComment"),
        "created_at": optional_instant(node, "dateCreated"),
        "total_quantity": required_int(node, "totalQuantity"),
        "received_quantity": required_int(node, "receivedQuantity"),
        **_snapshot(node, "origin"),
        **_snapshot(node, "destination"),
        "tags": tag_rows(keys, node),
        "line_items": [
            {
                **keys,
                "line_item_id": gid(
                    line.get("id"), "InventoryTransferLineItem", "lineItem.id"
                ),
                "title": optional_str(line, "title"),
                "inventory_item_id": optional_ref(
                    line, "inventoryItem", "InventoryItem"
                ),
                "total_quantity": required_int(line, "totalQuantity"),
                "shipped_quantity": required_int(line, "shippedQuantity"),
                "picked_for_shipment_quantity": required_int(
                    line, "pickedForShipmentQuantity"
                ),
                "processable_quantity": required_int(line, "processableQuantity"),
                "shippable_quantity": required_int(line, "shippableQuantity"),
            }
            for line in objects(node.get("lineItems"), "lineItems")
        ],
        "shipments": [
            {
                **keys,
                "position": index,
                "inventory_shipment_id": gid(
                    shipment.get("id"), "InventoryShipment", "shipment.id"
                ),
            }
            for index, shipment in enumerate(
                objects(node.get("shipments"), "shipments")
            )
        ],
    }


def parse_shipment(shop_id: str, node: JsonObject, read_at: datetime) -> Row:
    shipment_id = gid(node.get("id"), "InventoryShipment", "shipment.id")
    tracking = optional_object(node, "tracking")
    keys: Row = {
        "shop_id": shop_id,
        "inventory_shipment_id": shipment_id,
        "inventory_shipment_updated_at": read_at,
    }
    return {
        "shop_id": shop_id,
        "inventory_shipment_id": shipment_id,
        "updated_at": read_at,
        "name": required_str(node, "name"),
        "barcode": optional_str(node, "barcode"),
        "status": required_str(node, "status"),
        "created_at": optional_instant(node, "dateCreated"),
        "shipped_at": optional_instant(node, "dateShipped"),
        "received_at": optional_instant(node, "dateReceived"),
        "line_item_total_quantity": required_int(node, "lineItemTotalQuantity"),
        "total_accepted_quantity": required_int(node, "totalAcceptedQuantity"),
        "total_canceled_quantity": required_int(node, "totalCanceledQuantity"),
        "total_received_quantity": required_int(node, "totalReceivedQuantity"),
        "total_rejected_quantity": required_int(node, "totalRejectedQuantity"),
        "tracking_company": None
        if tracking is None
        else optional_str(tracking, "company"),
        "tracking_number": (
            None if tracking is None else optional_str(tracking, "trackingNumber")
        ),
        "tracking_url": None
        if tracking is None
        else optional_str(tracking, "trackingUrl"),
        "tracking_arrives_at": (
            None if tracking is None else optional_instant(tracking, "arrivesAt")
        ),
        "line_items": [
            {
                **keys,
                "line_item_id": gid(
                    line.get("id"), "InventoryShipmentLineItem", "lineItem.id"
                ),
                "inventory_item_id": optional_ref(
                    line, "inventoryItem", "InventoryItem"
                ),
                "quantity": required_int(line, "quantity"),
                "accepted_quantity": required_int(line, "acceptedQuantity"),
                "rejected_quantity": required_int(line, "rejectedQuantity"),
                "canceled_quantity": required_int(line, "canceledQuantity"),
                "unreceived_quantity": required_int(line, "unreceivedQuantity"),
                "created_at": required_instant(line, "createdAt"),
            }
            for line in objects(node.get("lineItems"), "lineItems")
        ],
    }
