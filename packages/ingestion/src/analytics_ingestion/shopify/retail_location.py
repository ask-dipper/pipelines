"""An order's retail location: where a retail order was created or completed,
not where it shipped from.

Shopify returns no location for online orders and for draft POS orders marked
as paid in Admin; both columns are then null. A response without the field,
or a location without its ID or name, breaks the contract.
"""

from __future__ import annotations

from analytics_ingestion.shopify.columns import text
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    gid,
    optional_object,
    required_str,
)
from analytics_ingestion.shopify.pipeline import Column, Row

COLUMNS: tuple[Column, ...] = (
    text(
        "retail_location_id",
        "Shopify global ID of the location where the retail order was created "
        "or completed; null for other orders.",
    ),
    text(
        "retail_location_name",
        "Name of that location when the order was loaded; null for other orders.",
    ),
)


def read(data: JsonObject) -> Row:
    location = optional_object(data, "retailLocation")
    if location is None:
        return {"retail_location_id": None, "retail_location_name": None}
    return {
        "retail_location_id": gid(location.get("id"), "Location", "retailLocation.id"),
        "retail_location_name": required_str(location, "name"),
    }
