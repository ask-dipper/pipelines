"""Raw inventory contract: table and column declarations.

Physical tables in the inventory dataset (``SHOPIFY_INVENTORY_DATASET``):

==============================================  ==============================
Table                                           Content
==============================================  ==============================
``locations``                                   One row per location version
``inventory_items``                             One row per item version
``inventory_items__country_harmonized_system_codes``  Customs codes by country
``inventory_levels``                            Stock of an item at a location
``inventory_transfers``                         One row per transfer version
``inventory_transfers__tags``                   Tags of a transfer
``inventory_transfers__line_items``             Items a transfer moves
``inventory_transfers__shipments``              Shipments of a transfer
``inventory_shipments``                         One row per shipment version
``inventory_shipments__line_items``             Items a shipment carries
``*_observations``                              Last read of each record
``inventory_batch_evidence``                    One row per entity per run
``shopify_*_rejects``                           Records that broke the contract
==============================================  ==============================

Every run is a full sweep: Shopify does not advance an inventory level's
``updatedAt`` for every stock change, and transfers and shipments have no
``updatedAt`` at all, so nothing can select only what changed. A record loads
as a version only when its content differs from the content last read
(``content_hash``). The key is the record ID and ``updated_at``, the UTC
instant a run first read that content, and a version
lasts until the next one. History therefore resolves to the run cadence and
starts at the first load. Shopify's own timestamps are kept in
``shopify_updated_at`` and the ``<state>_updated_at`` columns of a level.
Every child row carries the keys of its version.

Each ``<entity>_observations`` table holds one row per record: the
``updated_at`` of its newest version, the hash of its content, and when a run
last read it. A record whose ``_observed_at`` there is before the
``observed_started_at`` of the latest evidence row of its entity with
``completeness = 'complete'`` no longer exists in Shopify.
"""

from __future__ import annotations

from analytics_ingestion.shopify.columns import (
    POSITION,
    SHOP_ID,
    Tables,
    boolean,
    decimal,
    evidence_columns,
    integer,
    nested,
    reject_columns,
    seen_columns,
    text,
    timestamp,
    version_metadata,
)
from analytics_ingestion.shopify.inventory_queries import QUANTITY_NAMES
from analytics_ingestion.shopify.pipeline import Column

LOCATIONS_TABLE = "locations"
ITEMS_TABLE = "inventory_items"
LEVELS_TABLE = "inventory_levels"
TRANSFERS_TABLE = "inventory_transfers"
SHIPMENTS_TABLE = "inventory_shipments"
EVIDENCE_TABLE = "inventory_batch_evidence"


LOCATION_ID = text("location_id", "Shopify global ID of the location.", False)
ITEM_ID = text("inventory_item_id", "Shopify global ID of the inventory item.", False)
LEVEL_ID = text(
    "inventory_level_id",
    "Shopify global ID of the inventory level, with its item ID as a query string.",
    False,
)
TRANSFER_ID = text("inventory_transfer_id", "Shopify global ID of the transfer.", False)
SHIPMENT_ID = text("inventory_shipment_id", "Shopify global ID of the shipment.", False)


def _version(record: str) -> Column:
    return timestamp(
        "updated_at",
        f"UTC instant a run first read this content of the {record}; the version key.",
        False,
    )


def _shopify_updated_at(record: str) -> Column:
    return timestamp("shopify_updated_at", f"Shopify updatedAt of the {record}.", False)


def _metadata(record: str) -> list[Column]:
    return version_metadata(record, "sweep")


def _seen(key: Column, record: str) -> list[Column]:
    return seen_columns(
        key, record, f"UTC instant a run last read the {record} whole.", "sweep"
    )


def _rejects(key: Column, record: str) -> list[Column]:
    return reject_columns(
        key, f"UTC instant the run read the rejected {record}.", subject="record"
    )


def _address(prefix: str, owner: str) -> list[Column]:
    return [
        text(f"{prefix}address1", f"First address line of the {owner}."),
        text(f"{prefix}address2", f"Second address line of the {owner}."),
        text(f"{prefix}city", f"City of the {owner}."),
        text(f"{prefix}province", f"Province or state of the {owner}."),
        text(f"{prefix}province_code", f"Province or state code of the {owner}."),
        text(f"{prefix}country", f"Country of the {owner}."),
        text(f"{prefix}country_code", f"Two-letter country code of the {owner}."),
        text(f"{prefix}zip", f"Postal code of the {owner}."),
        text(f"{prefix}phone", f"Phone number of the {owner}."),
        decimal(f"{prefix}latitude", f"Latitude of the {owner}."),
        decimal(f"{prefix}longitude", f"Longitude of the {owner}."),
    ]


LOCATION_COLUMNS = [
    SHOP_ID,
    LOCATION_ID,
    _version("location"),
    _shopify_updated_at("location"),
    text("legacy_id", "Numeric location ID shown in Shopify admin URLs."),
    text("name", "Location name.", False),
    boolean("is_active", "Whether the location can stock and fulfill.", False),
    boolean("address_verified", "Whether Shopify verified the address."),
    timestamp("created_at", "UTC instant Shopify created the location.", False),
    text("deactivated_at", "When the location was deactivated, as Shopify reports it."),
    boolean("fulfills_online_orders", "Whether the location fulfills online orders."),
    boolean(
        "is_fulfillment_service", "Whether a fulfillment service runs the location."
    ),
    boolean("ships_inventory", "Whether the location ships stock."),
    text("fulfillment_service_id", "Shopify global ID of the fulfillment service."),
    text("fulfillment_service_handle", "Handle of the fulfillment service."),
    text("fulfillment_service_name", "Name of the fulfillment service."),
    *_address("", "location"),
    text("local_pickup_instructions", "Instructions for local pickup customers."),
    text("local_pickup_time", "Expected local pickup time, such as ONE_HOUR."),
    *_metadata("location"),
]
ITEM_COLUMNS = [
    SHOP_ID,
    ITEM_ID,
    _version("inventory item"),
    _shopify_updated_at("inventory item"),
    text("legacy_id", "Numeric inventory item ID shown in Shopify admin URLs."),
    text("variant_id", "Shopify global ID of the variant the item stocks."),
    text("sku", "Stock keeping unit; null when none is set."),
    boolean("tracked", "Whether Shopify tracks stock of the item.", False),
    boolean("requires_shipping", "Whether the item needs shipping.", False),
    decimal("unit_cost_amount", "Unit cost the merchant entered."),
    text("unit_cost_currency_code", "Currency of the unit cost."),
    text("country_code_of_origin", "Two-letter code of the country of origin."),
    text("province_code_of_origin", "Province or state code of origin."),
    text("harmonized_system_code", "Harmonized System customs code."),
    decimal("weight_value", "Package weight of the item."),
    text("weight_unit", "Unit of the weight, such as POUNDS."),
    timestamp("created_at", "UTC instant Shopify created the item.", False),
    *_metadata("inventory item"),
]
_ITEM_KEYS = [
    SHOP_ID,
    ITEM_ID,
    timestamp("inventory_item_updated_at", "updated_at of the item version.", False),
]
ITEM_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("country_harmonized_system_codes",): [
        *_ITEM_KEYS,
        POSITION,
        text("country_code", "Two-letter code of the destination country.", False),
        text("harmonized_system_code", "Customs code for that country.", False),
    ],
}
LEVEL_COLUMNS = [
    SHOP_ID,
    LEVEL_ID,
    _version("inventory level"),
    _shopify_updated_at("inventory level"),
    ITEM_ID,
    LOCATION_ID,
    boolean("is_active", "Whether the item is stocked at the location.", False),
    timestamp("created_at", "UTC instant Shopify created the level.", False),
    *(
        column
        for name in QUANTITY_NAMES
        for column in (
            integer(f"{name}_quantity", f"Quantity in the {name} state.", False),
            timestamp(
                f"{name}_updated_at", f"Shopify updatedAt of the {name} quantity."
            ),
        )
    ),
    *_metadata("inventory level"),
]
_SNAPSHOT_COLUMNS = [
    column
    for end in ("origin", "destination")
    for column in (
        text(f"{end}_name", f"Name of the {end} when the transfer recorded it."),
        text(f"{end}_location_id", f"Shopify global ID of the {end} location."),
        timestamp(f"{end}_snapshotted_at", f"UTC instant the {end} was recorded."),
        *_address(f"{end}_", f"{end} as recorded"),
    )
]
TRANSFER_COLUMNS = [
    SHOP_ID,
    TRANSFER_ID,
    _version("transfer"),
    text("name", "Transfer name, such as #T0001.", False),
    text("reference_name", "Reference the merchant entered."),
    text(
        "status", "DRAFT, READY_TO_SHIP, IN_PROGRESS, TRANSFERRED or CANCELED.", False
    ),
    text("note", "Note on the transfer."),
    boolean(
        "has_timeline_comment", "Whether the transfer timeline has a comment.", False
    ),
    timestamp("created_at", "UTC instant the transfer was created."),
    integer("total_quantity", "Units the transfer moves.", False),
    integer("received_quantity", "Units received at the destination.", False),
    *_SNAPSHOT_COLUMNS,
    *_metadata("transfer"),
]
_TRANSFER_KEYS = [
    SHOP_ID,
    TRANSFER_ID,
    timestamp(
        "inventory_transfer_updated_at", "updated_at of the transfer version.", False
    ),
]
TRANSFER_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tags",): [*_TRANSFER_KEYS, POSITION, text("tag", "Transfer tag.", False)],
    ("line_items",): [
        *_TRANSFER_KEYS,
        text("line_item_id", "Shopify global ID of the transfer line item.", False),
        text("title", "Title of the item."),
        text("inventory_item_id", "Shopify global ID of the inventory item."),
        integer("total_quantity", "Units of the item to transfer.", False),
        integer("shipped_quantity", "Units shipped.", False),
        integer("picked_for_shipment_quantity", "Units picked for a shipment.", False),
        integer("processable_quantity", "Units that can still be processed.", False),
        integer("shippable_quantity", "Units that can still ship.", False),
    ],
    ("shipments",): [*_TRANSFER_KEYS, POSITION, SHIPMENT_ID],
}
SHIPMENT_COLUMNS = [
    SHOP_ID,
    SHIPMENT_ID,
    _version("shipment"),
    text("name", "Shipment name, such as #T0001-1.", False),
    text("barcode", "Barcode of the shipment."),
    text("status", "DRAFT, IN_TRANSIT, PARTIALLY_RECEIVED or RECEIVED.", False),
    timestamp("created_at", "UTC instant the shipment was created."),
    timestamp("shipped_at", "UTC instant the shipment shipped."),
    timestamp("received_at", "UTC instant the shipment was received."),
    integer("line_item_total_quantity", "Units across the line items.", False),
    integer("total_accepted_quantity", "Units accepted at receiving.", False),
    integer("total_canceled_quantity", "Units canceled.", False),
    integer("total_received_quantity", "Units received.", False),
    integer("total_rejected_quantity", "Units rejected at receiving.", False),
    text("tracking_company", "Carrier of the shipment."),
    text("tracking_number", "Carrier tracking number."),
    text("tracking_url", "Carrier tracking URL."),
    timestamp("tracking_arrives_at", "UTC instant the shipment is expected to arrive."),
    *_metadata("shipment"),
]
SHIPMENT_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("line_items",): [
        SHOP_ID,
        SHIPMENT_ID,
        timestamp(
            "inventory_shipment_updated_at",
            "updated_at of the shipment version.",
            False,
        ),
        text("line_item_id", "Shopify global ID of the shipment line item.", False),
        text("inventory_item_id", "Shopify global ID of the inventory item."),
        integer("quantity", "Units shipped.", False),
        integer("accepted_quantity", "Units accepted at receiving.", False),
        integer("rejected_quantity", "Units rejected at receiving.", False),
        integer("canceled_quantity", "Units canceled.", False),
        integer("unreceived_quantity", "Units not yet received.", False),
        timestamp("created_at", "UTC instant the line item was created.", False),
    ],
}
EVIDENCE_COLUMNS = evidence_columns(
    "locations, inventoryItems, inventoryLevels, inventoryTransfers or "
    "inventoryShipments",
    kinds="sweep",
    window_start="Start of the covered window; every sweep covers all time.",
    window_end="UTC instant the run was scheduled for.",
    completeness=(
        "complete, or partial when records vanished during the read or were rejected."
    ),
    rejects="Records the run rejected.",
)


def seen_table(record: str) -> str:
    return f"{record}_observations"


def rejects_table(record: str) -> str:
    return f"shopify_{record}_rejects"


# Record name in table names -> its key column and how descriptions name it.
_RECORDS = {
    "location": (LOCATION_ID, "location"),
    "inventory_item": (ITEM_ID, "inventory item"),
    "inventory_level": (LEVEL_ID, "inventory level"),
    "inventory_transfer": (TRANSFER_ID, "transfer"),
    "inventory_shipment": (SHIPMENT_ID, "shipment"),
}
# Record name -> (key column, its observation and reject columns).
RECORDS: dict[str, tuple[Column, list[Column], list[Column]]] = {
    record: (key, _seen(key, label), _rejects(key, label))
    for record, (key, label) in _RECORDS.items()
}

TABLES: Tables = {
    LOCATIONS_TABLE: LOCATION_COLUMNS,
    ITEMS_TABLE: ITEM_COLUMNS,
    **nested(ITEMS_TABLE, ITEM_NESTED_TABLES),
    LEVELS_TABLE: LEVEL_COLUMNS,
    TRANSFERS_TABLE: TRANSFER_COLUMNS,
    **nested(TRANSFERS_TABLE, TRANSFER_NESTED_TABLES),
    SHIPMENTS_TABLE: SHIPMENT_COLUMNS,
    **nested(SHIPMENTS_TABLE, SHIPMENT_NESTED_TABLES),
    EVIDENCE_TABLE: EVIDENCE_COLUMNS,
    **{seen_table(record): seen for record, (_, seen, _) in RECORDS.items()},
    **{rejects_table(record): rejects for record, (_, _, rejects) in RECORDS.items()},
}

DATASET_DESCRIPTION = (
    "Raw Shopify inventory: the versions of each location, inventory item, "
    "stock level, transfer and shipment that ingestion read, with run evidence."
)
# Physical table -> meaning. Columns are described where they are declared.
TABLE_DESCRIPTIONS = {
    LOCATIONS_TABLE: (
        "One row per (shop_id, location_id, updated_at): a location version."
    ),
    ITEMS_TABLE: (
        "One row per (shop_id, inventory_item_id, updated_at): an inventory item "
        "version."
    ),
    "inventory_items__country_harmonized_system_codes": (
        "One row per country-specific customs code of an item version."
    ),
    LEVELS_TABLE: (
        "One row per (shop_id, inventory_level_id, updated_at): the stock of one "
        "item at one location, in every quantity state."
    ),
    TRANSFERS_TABLE: (
        "One row per (shop_id, inventory_transfer_id, updated_at): a transfer version."
    ),
    "inventory_transfers__tags": "One row per tag of a transfer version.",
    "inventory_transfers__line_items": "One row per line item of a transfer version.",
    "inventory_transfers__shipments": "One row per shipment of a transfer version.",
    SHIPMENTS_TABLE: (
        "One row per (shop_id, inventory_shipment_id, updated_at): a shipment version."
    ),
    "inventory_shipments__line_items": "One row per line item of a shipment version.",
    EVIDENCE_TABLE: (
        "One row per entity per successful run, written after its records load."
    ),
    **{
        seen_table(record): f"One row per {label}: content hash and time of last read."
        for record, (_, label) in _RECORDS.items()
    },
    **{
        rejects_table(
            record
        ): f"One row per read of a {label} that failed the contract."
        for record, (_, label) in _RECORDS.items()
    },
}
