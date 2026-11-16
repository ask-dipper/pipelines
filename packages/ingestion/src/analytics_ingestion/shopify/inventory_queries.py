"""Exact Admin GraphQL documents for the raw inventory source.

Every document reads a whole connection by ``$after``; a sweep reads all of
it. Inventory levels are read location by location. Fields Shopify derives
from other records and changes without an edit, such as whether a location
has unfulfilled orders, are left out, so they add no versions. Changing a
selection changes ``INVENTORY_QUERY_VERSION`` automatically.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from analytics_ingestion.shopify.graphql import MONEY_V2, Nested
from analytics_ingestion.shopify.queries import API_VERSION, PAGE_INFO

# Every quantity state Shopify defines; a level row has a column for each.
QUANTITY_NAMES = (
    "available",
    "committed",
    "damaged",
    "incoming",
    "on_hand",
    "quality_control",
    "reserved",
    "safety_stock",
)
_ADDRESS = (
    "address { address1 address2 city province provinceCode country "
    "countryCode zip phone latitude longitude }"
)
LOCATION_FIELDS = (
    "id legacyResourceId name isActive addressVerified createdAt updatedAt "
    "deactivatedAt fulfillsOnlineOrders isFulfillmentService shipsInventory "
    f"fulfillmentService {{ id handle serviceName }} {_ADDRESS} "
    "localPickupSettingsV2 { instructions pickupTime }"
)
ITEM_FIELDS = (
    "id legacyResourceId sku tracked requiresShipping "
    f"unitCost {MONEY_V2} countryCodeOfOrigin provinceCodeOfOrigin "
    "harmonizedSystemCode measurement { weight { unit value } } createdAt "
    # An inventory item belongs to one variant; a second page fails the record.
    "updatedAt variants(first: 1) { nodes { id } pageInfo { hasNextPage } }"
)
_NAMES = ", ".join(f'"{name}"' for name in QUANTITY_NAMES)
LEVEL_FIELDS = (
    "id isActive createdAt updatedAt item { id } location { id } "
    f"quantities(names: [{_NAMES}]) {{ name quantity updatedAt }}"
)
_SNAPSHOT = f"name snapshottedAt location {{ id }} {_ADDRESS}"
TRANSFER_FIELDS = (
    "id name referenceName status note tags dateCreated totalQuantity "
    f"receivedQuantity hasTimelineComment origin {{ {_SNAPSHOT} }} "
    f"destination {{ {_SNAPSHOT} }}"
)
TRANSFER_LINE_FIELDS = (
    "id title inventoryItem { id } totalQuantity shippedQuantity "
    "pickedForShipmentQuantity processableQuantity shippableQuantity"
)
SHIPMENT_FIELDS = (
    "id name barcode status dateCreated dateShipped dateReceived "
    "lineItemTotalQuantity totalAcceptedQuantity totalCanceledQuantity "
    "totalReceivedQuantity totalRejectedQuantity "
    "tracking { company trackingNumber trackingUrl arrivesAt }"
)
SHIPMENT_LINE_FIELDS = (
    "id inventoryItem { id } quantity acceptedQuantity rejectedQuantity "
    "canceledQuantity unreceivedQuantity createdAt"
)


@dataclass(frozen=True)
class Listing:
    """One root connection read whole: its kind, as in its global IDs, and its
    page query, which takes ``$after`` (and ``$id`` for ``scope``)."""

    connection: str
    kind: str
    fields: str
    page_size: int
    nested: dict[str, Nested]
    arguments: str = ""
    # A connection under one node, such as a location's levels.
    scope: str | None = None

    @property
    def page_query(self) -> str:
        arguments = f"first: {self.page_size}, after: $after"
        if self.arguments:
            arguments = f"{arguments}, {self.arguments}"
        fields = " ".join(
            [self.fields, *(child.select(key) for key, child in self.nested.items())]
        )
        connection = (
            f"{self.connection}({arguments}) {{ nodes {{ {fields} }} {PAGE_INFO} }}"
        )
        if self.scope is None:
            return f"query($after: String) {{ {connection} }}"
        return (
            f"query($id: ID!, $after: String) {{ node(id: $id) {{ id "
            f"... on {self.scope} {{ {connection} }} }} }}"
        )


LOCATIONS = Listing(
    "locations",
    "Location",
    LOCATION_FIELDS,
    100,
    {},
    "includeInactive: true, includeLegacy: true",
)
ITEMS = Listing(
    "inventoryItems",
    "InventoryItem",
    ITEM_FIELDS,
    250,
    {
        "countryHarmonizedSystemCodes": Nested(
            "countryCode harmonizedSystemCode", 5, 250
        )
    },
)
LEVELS = Listing(
    "inventoryLevels",
    "InventoryLevel",
    LEVEL_FIELDS,
    250,
    {},
    "includeInactive: true",
    scope="Location",
)
TRANSFERS = Listing(
    "inventoryTransfers",
    "InventoryTransfer",
    TRANSFER_FIELDS,
    50,
    {
        "lineItems": Nested(TRANSFER_LINE_FIELDS, 50, 250),
        "shipments": Nested("id", 10, 250),
    },
)
SHIPMENTS = Listing(
    "inventoryShipments",
    "InventoryShipment",
    SHIPMENT_FIELDS,
    50,
    {"lineItems": Nested(SHIPMENT_LINE_FIELDS, 50, 250)},
)
# The locations whose levels a run reads, active or not.
LOCATION_IDS = (
    "query($after: String) { locations(first: 250, after: $after, "
    f"includeInactive: true, includeLegacy: true) {{ nodes {{ id }} {PAGE_INFO} }} }}"
)


def query_version() -> str:
    material = "|".join(
        [
            API_VERSION,
            LOCATION_IDS,
            *(
                listing.page_query
                for listing in (LOCATIONS, ITEMS, LEVELS, TRANSFERS, SHIPMENTS)
            ),
        ]
    )
    return hashlib.sha256(material.encode()).hexdigest()[:12]


INVENTORY_QUERY_VERSION = query_version()
