"""Column declarations shared by the Shopify raw contracts.

Each source's model module declares its own tables with these builders. The
column groups here hold the wording every source shares.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from analytics_ingestion.shopify.pipeline import Column

# Physical raw table name -> its columns. Each model module exports one
# ``TABLES`` mapping covering every table its source writes.
Tables = dict[str, Sequence[Column]]


def nested(root: str, tables: Mapping[tuple[str, ...], Sequence[Column]]) -> Tables:
    """Physical names of the child tables dlt nests under ``root``."""
    return {"__".join((root, *path)): columns for path, columns in tables.items()}


def text(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "text", nullable, description=description)


def timestamp(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "timestamp", nullable, description=description)


def boolean(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bool", nullable, description=description)


def integer(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "bigint", nullable, description=description)


def decimal(name: str, description: str, nullable: bool = True) -> Column:
    return Column(name, "decimal", nullable, description=description)


SHOP_ID = text("shop_id", "Shopify global ID of the shop the row was read from.", False)
POSITION = integer(
    "position", "Zero-based position in the source list; not a durable ID.", False
)


def metafield_columns(owner: str) -> list[Column]:
    """A metafield of an ``owner``, without the owner's keys."""
    return [
        text("metafield_id", "Shopify global ID of the metafield.", False),
        text("namespace", "Metafield namespace.", False),
        text("key", "Metafield key within its namespace.", False),
        text("type", "Metafield value type, such as single_line_text_field.", False),
        text("value", f"Value of the {owner} metafield as Shopify serializes it."),
        timestamp("created_at", "UTC instant the metafield was created."),
        timestamp("updated_at", "UTC instant the metafield last changed."),
    ]
