"""Shopify connector declarations for ingestion."""

from collections.abc import Callable, Mapping, Sequence
from datetime import timedelta
from typing import cast
from zoneinfo import ZoneInfo

from analytics_client_config import ClientConfig, Windowed
from analytics_client_config.sources import shopify as shopify_config

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import Declared, SourceDeclaration
from analytics_ingestion.shopify.reports import ReportKind

SETTINGS = SettingsFile(
    "shopify",
    ("{shop_domain}",),
    (
        Field(
            "shop_domain",
            "Store domain",
            "The store's myshopify.com domain, such as example.myshopify.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.myshopify\.com",
            rule="<shop>.myshopify.com",
        ),
        Field(
            "access_token",
            "Admin API access token",
            "The Admin API access token of a custom app with read scopes.",
            pattern=r".{20,}",
            rule="an Admin API access token",
        ),
    ),
)


def _shopify(tables: object, only: Sequence[str] | None = None) -> Declared:
    from analytics_ingestion.shopify.columns import Tables
    from analytics_ingestion.shopify.pipeline import column_hints

    return {
        table: column_hints(hints)
        for table, hints in cast(Tables, tables).items()
        if only is None or table in only
    }


def _orders_declared() -> Declared:
    from analytics_ingestion.shopify import model as order_model

    return _shopify(order_model.TABLES)


def _orders_loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.shopify.order_source import windowed
    from analytics_ingestion.shopify.report_source import midnight

    options = config.sources.get(shopify_config.ORDERS)
    assert options is not None
    floor = options.retain_from
    return (
        windowed()
        if floor is None
        else windowed(retain_from=midnight(floor, ZoneInfo(config.reporting_time_zone)))
    )


def _customers_declared() -> Declared:
    from analytics_ingestion.shopify import customer_model

    return _shopify(customer_model.TABLES)


def _customers_loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.shopify.customer_source import windowed

    options = config.sources.get(shopify_config.CUSTOMERS)
    assert options is not None
    return windowed(options.collect_tax_id, options.approved_metafields)


def _products_declared() -> Declared:
    from analytics_ingestion.shopify import product_model

    return _shopify(product_model.TABLES)


def _products_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.shopify.product_source import windowed

    return windowed()


def _inventory_declared() -> Declared:
    from analytics_ingestion.shopify import inventory_model

    return _shopify(inventory_model.TABLES)


def _inventory_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.shopify.inventory_source import windowed

    return windowed()


def _discounts_declared() -> Declared:
    from analytics_ingestion.shopify import discount_model

    return _shopify(discount_model.TABLES)


def _discounts_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.shopify.discount_source import windowed

    return windowed()


def _report_declared(table: str, *, finance: bool) -> Declared:
    from analytics_ingestion.shopify import finance_model, report_model

    tables = finance_model.TABLES if finance else report_model.TABLES
    return _shopify(tables, (table,))


DAYS_PER_RUN: Mapping[ReportKind, int] = {
    "inventory_history": 3,
    "costs": 7,
    "store_credit_transactions": 7,
    "sessions": 14,
    "landing_pages": 14,
    "gift_cards": 30,
    "store_credit_summaries": 30,
    "subscriptions": 30,
}
SHOPIFYQL_BUDGET = "shopifyql"


def _report(
    kind: ReportKind,
    *,
    finance: bool = False,
    history_trim: bool = False,
) -> SourceDeclaration:
    name = f"shopify_{kind}"

    def load_report(
        config: ClientConfig, _env: Mapping[str, str], _connection: str | None
    ) -> WindowedSource:
        from analytics_ingestion.shopify.report_source import windowed

        options = cast(Windowed | None, config.sources.raw(name))
        assert options is not None
        return (
            windowed(kind)
            if options.retain_from is None
            else windowed(kind, retain_from=options.retain_from)
        )

    def resolve_dataset(env: Mapping[str, str], _connection: str | None) -> str:
        from analytics_ingestion.shopify.settings import dataset_name

        return dataset_name(env, name).lower()

    return SourceDeclaration(
        name=name,
        connector="shopify",
        settings=SETTINGS,
        loader=load_report,
        declared_columns=lambda: _report_declared(kind, finance=finance),
        history_trim=history_trim,
        raw_schema_snapshot="shopify_finance" if finance else "shopify_reports",
        dataset=resolve_dataset,
        days_per_run=DAYS_PER_RUN[kind],
        api_budget=SHOPIFYQL_BUDGET,
    )


def _resolve_shopify_dataset(
    source: str,
) -> Callable[[Mapping[str, str], str | None], str]:
    def resolve(env: Mapping[str, str], _connection: str | None) -> str:
        from analytics_ingestion.shopify.settings import dataset_name

        return dataset_name(env, source).lower()

    return resolve


SOURCES: tuple[SourceDeclaration, ...] = (
    SourceDeclaration(
        name="shopify_orders",
        connector="shopify",
        settings=SETTINGS,
        loader=_orders_loader,
        declared_columns=_orders_declared,
        history_trim=True,
        dataset=_resolve_shopify_dataset("shopify_orders"),
        days_per_run=3,
        max_runtime=timedelta(hours=6),
        incremental=True,
    ),
    SourceDeclaration(
        name="shopify_customers",
        connector="shopify",
        settings=SETTINGS,
        loader=_customers_loader,
        declared_columns=_customers_declared,
        dataset=_resolve_shopify_dataset("shopify_customers"),
    ),
    SourceDeclaration(
        name="shopify_products",
        connector="shopify",
        settings=SETTINGS,
        loader=_products_loader,
        declared_columns=_products_declared,
        dataset=_resolve_shopify_dataset("shopify_products"),
    ),
    SourceDeclaration(
        name="shopify_inventory",
        connector="shopify",
        settings=SETTINGS,
        loader=_inventory_loader,
        declared_columns=_inventory_declared,
        dataset=_resolve_shopify_dataset("shopify_inventory"),
    ),
    SourceDeclaration(
        name="shopify_discounts",
        connector="shopify",
        settings=SETTINGS,
        loader=_discounts_loader,
        declared_columns=_discounts_declared,
        dataset=_resolve_shopify_dataset("shopify_discounts"),
    ),
    _report("sessions", history_trim=True),
    _report("landing_pages", history_trim=True),
    _report("costs"),
    _report("inventory_history", history_trim=True),
    _report("gift_cards", finance=True),
    _report("store_credit_summaries", finance=True),
    _report("store_credit_transactions", finance=True),
    _report("subscriptions", finance=True),
)
