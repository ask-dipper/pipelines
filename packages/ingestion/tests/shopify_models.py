"""Every Shopify raw contract, by the source name its raw dataset uses.

Each ``*_model`` module of ``analytics_ingestion.shopify`` exports its tables,
dataset description and table descriptions; tests iterate these so a new
table is covered without editing them.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass

from analytics_ingestion.shopify import (
    customer_model,
    discount_model,
    finance_model,
    inventory_model,
    product_model,
    report_model,
)
from analytics_ingestion.shopify import model as order_model
from analytics_ingestion.shopify.columns import Tables


@dataclass(frozen=True)
class Contract:
    source: str
    module: str
    description: str
    table_descriptions: Mapping[str, str]
    tables: Tables


CONTRACTS = [
    Contract(
        "shopify_orders",
        order_model.__name__,
        order_model.DATASET_DESCRIPTION,
        order_model.TABLE_DESCRIPTIONS,
        order_model.TABLES,
    ),
    Contract(
        "shopify_customers",
        customer_model.__name__,
        customer_model.DATASET_DESCRIPTION,
        customer_model.TABLE_DESCRIPTIONS,
        customer_model.TABLES,
    ),
    Contract(
        "shopify_products",
        product_model.__name__,
        product_model.DATASET_DESCRIPTION,
        product_model.TABLE_DESCRIPTIONS,
        product_model.TABLES,
    ),
    Contract(
        "shopify_inventory",
        inventory_model.__name__,
        inventory_model.DATASET_DESCRIPTION,
        inventory_model.TABLE_DESCRIPTIONS,
        inventory_model.TABLES,
    ),
    Contract(
        "shopify_discounts",
        discount_model.__name__,
        discount_model.DATASET_DESCRIPTION,
        discount_model.TABLE_DESCRIPTIONS,
        discount_model.TABLES,
    ),
    Contract(
        "shopify_reports",
        report_model.__name__,
        report_model.DATASET_DESCRIPTION,
        report_model.TABLE_DESCRIPTIONS,
        report_model.TABLES,
    ),
    Contract(
        "shopify_finance",
        finance_model.__name__,
        finance_model.DATASET_DESCRIPTION,
        finance_model.TABLE_DESCRIPTIONS,
        finance_model.TABLES,
    ),
]
