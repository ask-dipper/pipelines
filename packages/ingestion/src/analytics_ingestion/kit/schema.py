"""dlt column hints from a source's field declarations.

Every decimal column keeps the same exact precision, so money and other
decimals load identically on DuckDB, DuckLake and Snowflake.
"""

from collections.abc import Collection, Mapping

from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns

DECIMAL_PRECISION = 38
DECIMAL_SCALE = 9


def column(
    name: str, data_type: TDataType, *, nullable: bool, description: str | None = None
) -> TColumnSchema:
    """One column's hint; decimals get ``DECIMAL_PRECISION`` and ``DECIMAL_SCALE``."""
    hint: TColumnSchema = {"name": name, "data_type": data_type, "nullable": nullable}
    if description is not None:
        hint["description"] = description
    if data_type == "decimal":
        hint["precision"] = DECIMAL_PRECISION
        hint["scale"] = DECIMAL_SCALE
    return hint


def columns(
    fields: Mapping[str, tuple[TDataType, str]], keys: Collection[str] = ()
) -> TTableSchemaColumns:
    """Hints for ``name -> (type, description)``; only ``keys`` are not null."""
    return {
        name: column(name, data_type, nullable=name not in keys, description=about)
        for name, (data_type, about) in fields.items()
    }


def text_columns(
    fields: Mapping[str, str], keys: Collection[str] = ()
) -> TTableSchemaColumns:
    """Hints for source-text fields, ``name -> description``."""
    return columns({name: ("text", about) for name, about in fields.items()}, keys)
