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

from analytics_ingestion.shopify.inventory_queries import QUANTITY_NAMES
from analytics_ingestion.shopify.pipeline import Column

LOCATIONS_TABLE = "locations"
ITEMS_TABLE = "inventory_items"
LEVELS_TABLE = "inventory_levels"
TRANSFERS_TABLE = "inventory_transfers"
SHIPMENTS_TABLE = "inventory_shipments"
EVIDENCE_TABLE = "inventory_batch_evidence"


def _t(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "text", nullable, description=description)


def _ts(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "timestamp", nullable, description=description)


def _b(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bool", nullable, description=description)


def _n(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bigint", nullable, description=description)


def _d(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "decimal", nullable, description=description)


SHOP_ID = _t("shop_id", "Shopify global ID of the shop the row was read from.", False)
BATCH_ID = _t("batch_id", "Dagster run ID of the ingestion run.", False)
LOCATION_ID = _t("location_id", "Shopify global ID of the location.", False)
ITEM_ID = _t("inventory_item_id", "Shopify global ID of the inventory item.", False)
LEVEL_ID = _t(
    "inventory_level_id",
    "Shopify global ID of the inventory level, with its item ID as a query string.",
    False,
)
TRANSFER_ID = _t("inventory_transfer_id", "Shopify global ID of the transfer.", False)
SHIPMENT_ID = _t("inventory_shipment_id", "Shopify global ID of the shipment.", False)
_POSITION = _n(
    "position", "Zero-based position in the source list; not a durable ID.", False
)


def _version(record: str) -> Column:
    return _ts(
        "updated_at",
        f"UTC instant a run first read this content of the {record}; the version key.",
        False,
    )


def _shopify_updated_at(record: str) -> Column:
    return _ts("shopify_updated_at", f"Shopify updatedAt of the {record}.", False)


def _read(record: str) -> list[Column]:
    return [
        _t("_batch_id", "Dagster run ID of the run that loaded the row.", False),
        _ts("_observed_at", f"UTC instant ingestion read the {record}.", False),
        _t("_extraction_kind", "How the run read the record: sweep.", False),
        _t(
            "content_hash",
            f"SHA-256 of the {record}'s parsed fields and children, without "
            "updated_at fields.",
            False,
        ),
    ]


def _metadata(record: str) -> list[Column]:
    return [
        *_read(record),
        _t("_query_version", "Fingerprint of the GraphQL query documents used.", False),
        _n(
            "_extraction_revision",
            f"Raw contract revision that parsed the {record}.",
            False,
        ),
        _t(
            "_api_version",
            f"Shopify Admin API version that served the {record}.",
            False,
        ),
    ]


def _seen(key: Column, record: str) -> list[Column]:
    return [
        SHOP_ID,
        key,
        _ts("updated_at", f"UTC instant a run last read the {record} whole.", False),
        *_read(record),
    ]


def _rejects(key: Column, record: str) -> list[Column]:
    return [
        SHOP_ID,
        key,
        _ts("updated_at", f"UTC instant the run read the rejected {record}.", False),
        _t("run_id", "Dagster run ID of the run that rejected the record.", False),
        _t("error", "Why the record failed the field contract.", False),
        _ts("rejected_at", "UTC instant the run recorded the reject.", False),
    ]


def _address(prefix: str, owner: str) -> list[Column]:
    return [
        _t(f"{prefix}address1", f"First address line of the {owner}."),
        _t(f"{prefix}address2", f"Second address line of the {owner}."),
        _t(f"{prefix}city", f"City of the {owner}."),
        _t(f"{prefix}province", f"Province or state of the {owner}."),
        _t(f"{prefix}province_code", f"Province or state code of the {owner}."),
        _t(f"{prefix}country", f"Country of the {owner}."),
        _t(f"{prefix}country_code", f"Two-letter country code of the {owner}."),
        _t(f"{prefix}zip", f"Postal code of the {owner}."),
        _t(f"{prefix}phone", f"Phone number of the {owner}."),
        _d(f"{prefix}latitude", f"Latitude of the {owner}."),
        _d(f"{prefix}longitude", f"Longitude of the {owner}."),
    ]


LOCATION_COLUMNS = [
    SHOP_ID,
    LOCATION_ID,
    _version("location"),
    _shopify_updated_at("location"),
    _t("legacy_id", "Numeric location ID shown in Shopify admin URLs."),
    _t("name", "Location name.", False),
    _b("is_active", "Whether the location can stock and fulfill.", False),
    _b("address_verified", "Whether Shopify verified the address."),
    _ts("created_at", "UTC instant Shopify created the location.", False),
    _t("deactivated_at", "When the location was deactivated, as Shopify reports it."),
    _b("fulfills_online_orders", "Whether the location fulfills online orders."),
    _b("is_fulfillment_service", "Whether a fulfillment service runs the location."),
    _b("ships_inventory", "Whether the location ships stock."),
    _t("fulfillment_service_id", "Shopify global ID of the fulfillment service."),
    _t("fulfillment_service_handle", "Handle of the fulfillment service."),
    _t("fulfillment_service_name", "Name of the fulfillment service."),
    *_address("", "location"),
    _t("local_pickup_instructions", "Instructions for local pickup customers."),
    _t("local_pickup_time", "Expected local pickup time, such as ONE_HOUR."),
    *_metadata("location"),
]
ITEM_COLUMNS = [
    SHOP_ID,
    ITEM_ID,
    _version("inventory item"),
    _shopify_updated_at("inventory item"),
    _t("legacy_id", "Numeric inventory item ID shown in Shopify admin URLs."),
    _t("variant_id", "Shopify global ID of the variant the item stocks."),
    _t("sku", "Stock keeping unit; null when none is set."),
    _b("tracked", "Whether Shopify tracks stock of the item.", False),
    _b("requires_shipping", "Whether the item needs shipping.", False),
    _d("unit_cost_amount", "Unit cost the merchant entered."),
    _t("unit_cost_currency_code", "Currency of the unit cost."),
    _t("country_code_of_origin", "Two-letter code of the country of origin."),
    _t("province_code_of_origin", "Province or state code of origin."),
    _t("harmonized_system_code", "Harmonized System customs code."),
    _d("weight_value", "Package weight of the item."),
    _t("weight_unit", "Unit of the weight, such as POUNDS."),
    _ts("created_at", "UTC instant Shopify created the item.", False),
    *_metadata("inventory item"),
]
_ITEM_KEYS = [
    SHOP_ID,
    ITEM_ID,
    _ts("inventory_item_updated_at", "updated_at of the item version.", False),
]
ITEM_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("country_harmonized_system_codes",): [
        *_ITEM_KEYS,
        _POSITION,
        _t("country_code", "Two-letter code of the destination country.", False),
        _t("harmonized_system_code", "Customs code for that country.", False),
    ],
}
LEVEL_COLUMNS = [
    SHOP_ID,
    LEVEL_ID,
    _version("inventory level"),
    _shopify_updated_at("inventory level"),
    ITEM_ID,
    LOCATION_ID,
    _b("is_active", "Whether the item is stocked at the location.", False),
    _ts("created_at", "UTC instant Shopify created the level.", False),
    *(
        column
        for name in QUANTITY_NAMES
        for column in (
            _n(f"{name}_quantity", f"Quantity in the {name} state.", False),
            _ts(f"{name}_updated_at", f"Shopify updatedAt of the {name} quantity."),
        )
    ),
    *_metadata("inventory level"),
]
_SNAPSHOT_COLUMNS = [
    column
    for end in ("origin", "destination")
    for column in (
        _t(f"{end}_name", f"Name of the {end} when the transfer recorded it."),
        _t(f"{end}_location_id", f"Shopify global ID of the {end} location."),
        _ts(f"{end}_snapshotted_at", f"UTC instant the {end} was recorded."),
        *_address(f"{end}_", f"{end} as recorded"),
    )
]
TRANSFER_COLUMNS = [
    SHOP_ID,
    TRANSFER_ID,
    _version("transfer"),
    _t("name", "Transfer name, such as #T0001.", False),
    _t("reference_name", "Reference the merchant entered."),
    _t("status", "DRAFT, READY_TO_SHIP, IN_PROGRESS, TRANSFERRED or CANCELED.", False),
    _t("note", "Note on the transfer."),
    _b("has_timeline_comment", "Whether the transfer timeline has a comment.", False),
    _ts("created_at", "UTC instant the transfer was created."),
    _n("total_quantity", "Units the transfer moves.", False),
    _n("received_quantity", "Units received at the destination.", False),
    *_SNAPSHOT_COLUMNS,
    *_metadata("transfer"),
]
_TRANSFER_KEYS = [
    SHOP_ID,
    TRANSFER_ID,
    _ts("inventory_transfer_updated_at", "updated_at of the transfer version.", False),
]
TRANSFER_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("tags",): [*_TRANSFER_KEYS, _POSITION, _t("tag", "Transfer tag.", False)],
    ("line_items",): [
        *_TRANSFER_KEYS,
        _t("line_item_id", "Shopify global ID of the transfer line item.", False),
        _t("title", "Title of the item."),
        _t("inventory_item_id", "Shopify global ID of the inventory item."),
        _n("total_quantity", "Units of the item to transfer.", False),
        _n("shipped_quantity", "Units shipped.", False),
        _n("picked_for_shipment_quantity", "Units picked for a shipment.", False),
        _n("processable_quantity", "Units that can still be processed.", False),
        _n("shippable_quantity", "Units that can still ship.", False),
    ],
    ("shipments",): [*_TRANSFER_KEYS, _POSITION, SHIPMENT_ID],
}
SHIPMENT_COLUMNS = [
    SHOP_ID,
    SHIPMENT_ID,
    _version("shipment"),
    _t("name", "Shipment name, such as #T0001-1.", False),
    _t("barcode", "Barcode of the shipment."),
    _t("status", "DRAFT, IN_TRANSIT, PARTIALLY_RECEIVED or RECEIVED.", False),
    _ts("created_at", "UTC instant the shipment was created."),
    _ts("shipped_at", "UTC instant the shipment shipped."),
    _ts("received_at", "UTC instant the shipment was received."),
    _n("line_item_total_quantity", "Units across the line items.", False),
    _n("total_accepted_quantity", "Units accepted at receiving.", False),
    _n("total_canceled_quantity", "Units canceled.", False),
    _n("total_received_quantity", "Units received.", False),
    _n("total_rejected_quantity", "Units rejected at receiving.", False),
    _t("tracking_company", "Carrier of the shipment."),
    _t("tracking_number", "Carrier tracking number."),
    _t("tracking_url", "Carrier tracking URL."),
    _ts("tracking_arrives_at", "UTC instant the shipment is expected to arrive."),
    *_metadata("shipment"),
]
SHIPMENT_NESTED_TABLES: dict[tuple[str, ...], list[Column]] = {
    ("line_items",): [
        SHOP_ID,
        SHIPMENT_ID,
        _ts(
            "inventory_shipment_updated_at",
            "updated_at of the shipment version.",
            False,
        ),
        _t("line_item_id", "Shopify global ID of the shipment line item.", False),
        _t("inventory_item_id", "Shopify global ID of the inventory item."),
        _n("quantity", "Units shipped.", False),
        _n("accepted_quantity", "Units accepted at receiving.", False),
        _n("rejected_quantity", "Units rejected at receiving.", False),
        _n("canceled_quantity", "Units canceled.", False),
        _n("unreceived_quantity", "Units not yet received.", False),
        _ts("created_at", "UTC instant the line item was created.", False),
    ],
}
EVIDENCE_COLUMNS = [
    SHOP_ID,
    BATCH_ID,
    _t(
        "entity",
        "What the row covers: locations, inventoryItems, inventoryLevels, "
        "inventoryTransfers or inventoryShipments.",
        False,
    ),
    _t("kind", "Run kind: sweep.", False),
    _ts(
        "window_start",
        "Start of the covered window; every sweep covers all time.",
        False,
    ),
    _ts("window_end", "UTC instant the run was scheduled for.", False),
    _t(
        "completeness",
        "complete, or partial when records vanished during the read or were rejected.",
        False,
    ),
    _b("is_full_sweep", "Whether the run read every record of the entity.", False),
    _ts("observed_started_at", "UTC instant extraction started."),
    _ts("observed_finished_at", "UTC instant extraction finished."),
    _ts("completed_at", "UTC instant the run recorded this evidence after its load."),
    _n("records_observed", "Complete records the run read."),
    _n("versions_loaded", "Records whose content had changed, loaded as versions."),
    _n("rejects", "Records the run rejected."),
    _n("pages", "Source pages the run read."),
    _t("load_ids", "Comma-separated dlt load IDs the run committed."),
    _t("api_version", "Shopify Admin API version the run used.", False),
    _t("query_version", "Fingerprint of the GraphQL query documents used.", False),
    _n("extraction_revision", "Raw contract revision of the run's parser."),
]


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
