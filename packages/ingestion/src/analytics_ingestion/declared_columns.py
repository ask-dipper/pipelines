"""Each source's statically declared raw tables and columns.

Keys are client.yaml source names; each maps the tables its loads write,
by dlt's normalized table name, to their dlt column hints. A source whose
columns dlt infers from the data it reads is in ``INFERRED`` instead.
``raw_columns_add`` adds what a source declares to its existing tables
(ADR 0066), and the raw schema snapshots in the ingestion tests are built
from this mapping.
"""

from collections.abc import Mapping, Sequence

from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns

from analytics_ingestion.fairing import source as fairing
from analytics_ingestion.google_ads import source as google_ads
from analytics_ingestion.google_search_console import source as search_console
from analytics_ingestion.gorgias import tables as gorgias_tables
from analytics_ingestion.kit.schema import columns, text_columns
from analytics_ingestion.klaviyo import source as klaviyo
from analytics_ingestion.loop_returns import source as loop_returns
from analytics_ingestion.meta_ads import source as meta_ads
from analytics_ingestion.meta_ads.actions import ACTION
from analytics_ingestion.northbeam import source as northbeam
from analytics_ingestion.okendo import source as okendo
from analytics_ingestion.postscript import source as postscript
from analytics_ingestion.rivo import tables as rivo_tables
from analytics_ingestion.roster import tables as roster_tables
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
from analytics_ingestion.shopify.pipeline import column_hints
from analytics_ingestion.tiktok_ads import source as tiktok_ads
from analytics_ingestion.veracore import tables as veracore_tables

Declared = Mapping[str, TTableSchemaColumns]

# Sources whose raw columns come from the data each load reads.
INFERRED = frozenset({"bigquery", "ga4", "google_sheets", "impact_radius", "snowflake"})


def _named(hints: Sequence[TColumnSchema]) -> TTableSchemaColumns:
    found: TTableSchemaColumns = {}
    for hint in hints:
        name = hint.get("name")
        if name is None:
            raise ValueError("A declared column has no name")
        found[name] = hint
    return found


def _shopify(tables: Tables, only: Sequence[str] | None = None) -> Declared:
    return {
        table: column_hints(hints)
        for table, hints in tables.items()
        if only is None or table in only
    }


def _meta_ads() -> Declared:
    return {
        "ad_accounts": columns(meta_ads.ACCOUNT, ("id",)),
        **{
            table: columns(fields, ("id",))
            for table, (_, fields, _, _) in meta_ads.OBJECTS.items()
        },
        **{
            table: columns(meta_ads.listed_fields(name), ("id",))
            for table, (_, name) in meta_ads.LISTED.items()
        },
        **{
            table: columns(fields, ("id",))
            for table, (_, fields, _) in meta_ads.ASSETS.items()
        },
        "ad_insights": columns(meta_ads.INSIGHT, ("ad_id", "date_start")),
        **{
            f"ad_insights__{name}": columns(ACTION, ("action_type",))
            for name in meta_ads.ACTION_LISTS
        },
        **{
            table: columns(
                meta_ads.breakdown_fields(table), ("ad_id", "date_start", *keys)
            )
            for table, (keys, _, _) in meta_ads.BREAKDOWNS.items()
        },
        **{
            f"{table}__{name}": columns(ACTION, ("action_type",))
            for table, (_, rich, _) in meta_ads.BREAKDOWNS.items()
            if rich
            for name in meta_ads.BREAKDOWN_ACTIONS
        },
    }


def _search_console() -> Declared:
    return {
        **{
            table: search_console.column_hints(table)
            for table in search_console.WINDOWED
        },
        search_console.SITEMAPS: columns(
            search_console.SITEMAP, search_console.SITEMAP_KEY
        ),
    }


REPORT_TABLES: tuple[Tables, ...] = (report_model.TABLES, finance_model.TABLES)


def _reports() -> dict[str, Declared]:
    """Each ShopifyQL report is a source of its own with one table."""
    return {
        f"shopify_{table}": _shopify(tables, (table,))
        for tables in REPORT_TABLES
        for table in tables
    }


DECLARED: Mapping[str, Declared] = {
    "shopify_orders": _shopify(order_model.TABLES),
    "shopify_customers": _shopify(customer_model.TABLES),
    "shopify_products": _shopify(product_model.TABLES),
    "shopify_inventory": _shopify(inventory_model.TABLES),
    "shopify_discounts": _shopify(discount_model.TABLES),
    **_reports(),
    "loop_returns": {loop_returns.RETURNS_TABLE: loop_returns.column_hints()},
    search_console.SOURCE: _search_console(),
    google_ads.SOURCE: {
        name: {**google_ads.CUSTOMER_COLUMN, **google_ads.columns(table)}
        for name, table in {**google_ads.ENTITIES, **google_ads.REPORTS}.items()
    },
    meta_ads.SOURCE: _meta_ads(),
    tiktok_ads.SOURCE: {
        **{
            table: text_columns(fields, (tiktok_ads.ENTITY_KEYS[table],))
            for table, fields in tiktok_ads.ENTITY_FIELDS.items()
        },
        "ad_daily_report": text_columns(
            tiktok_ads.REPORT_FIELDS, ("ad_id", "stat_time_day")
        ),
    },
    "roster": {name: table.columns() for name, table in roster_tables.TABLES.items()},
    "veracore": {
        **{name: table.columns() for name, table in veracore_tables.TABLES.items()},
        **{
            f"{name}__{child}": columns(fields)
            for name, table in veracore_tables.TABLES.items()
            for child, fields in table.nested.items()
        },
    },
    "gorgias": {name: table.columns() for name, table in gorgias_tables.TABLES.items()},
    klaviyo.SOURCE: {table.name: _named(table.columns) for table in klaviyo.TABLES},
    fairing.SOURCE: {
        fairing.RESPONSES: columns(fairing.RESPONSE_FIELDS, fairing.KEY),
        fairing.RESPONSE_IDS: columns(fairing.RESPONSE_ID_FIELDS, fairing.KEY),
        fairing.QUESTIONS: columns(fairing.QUESTION_FIELDS, fairing.KEY),
    },
    okendo.SOURCE: {okendo.REVIEWS: okendo.COLUMNS},
    postscript.SOURCE: {
        postscript.SUBSCRIBERS: columns(postscript.SUBSCRIBER_FIELDS, postscript.KEY),
        postscript.SUBSCRIBER_IDS: columns(
            postscript.SUBSCRIBER_ID_FIELDS, postscript.KEY
        ),
        postscript.KEYWORDS: columns(postscript.KEYWORD_FIELDS, postscript.KEY),
    },
    "rivo": {
        spec.name: columns(spec.fields, rivo_tables.KEY) for spec in rivo_tables.SPECS
    },
    northbeam.SOURCE: {
        northbeam.SALES: columns(northbeam.SALES_FIELDS, northbeam.SALES_KEY)
    },
}


def declared(source: str) -> Declared | None:
    """The columns ``source`` declares, as client.yaml lists it: a named
    connection such as ``veracore.<name>`` declares its source's (ADR 0067).
    None for a source whose loads infer its columns."""
    return DECLARED.get(source.partition(".")[0])
