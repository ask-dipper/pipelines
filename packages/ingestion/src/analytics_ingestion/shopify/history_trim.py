"""Which Shopify rows lie before a history trim's cutoff (ADR 0065).

``kit.history_trim`` counts, deletes and records the rows these name. Orders
are cut by when they were placed in the reporting time zone, with their
nested rows and their listed IDs; a report is cut by its shop-local ``day``,
and only when the shop's calendar is the reporting time zone.
"""

from collections.abc import Mapping, Sequence
from zoneinfo import ZoneInfo

from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit.history_trim import (
    HistoryTrim,
    Predicate,
    Trim,
    TrimTimeZoneMismatch,
    tables,
)
from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.order_source import TABLES
from analytics_ingestion.shopify.report_source import table, verify_shop_zone
from analytics_ingestion.shopify.reports import ReportKind


def _orders(sql: SqlClientBase[object], trim: Trim) -> dict[str, Predicate]:
    """Orders placed before the cutoff, their nested rows, and their listed IDs.

    An ID whose order never loaded stays until the next load replaces the list.
    """
    root, ids = TABLES[0], TABLES[1].name
    names = tables(sql, sql.dataset_name)
    chosen: dict[str, Predicate] = {}
    if root.name not in names:
        return chosen
    relation = sql.make_qualified_table_name(root.name)
    before = "coalesce(processed_at, created_at) < %s"
    cutoff = trim.instant
    if ids in names:
        older = f"select shop_id, order_id from {relation} where {before}"
        chosen[ids] = (
            sql.make_qualified_table_name(ids),
            f"(shop_id, order_id) in ({older})",
            (cutoff,),
        )
    for child in root.nested:
        if child in names:
            chosen[child] = (
                sql.make_qualified_table_name(child),
                f"_dlt_root_id in (select _dlt_id from {relation} where {before})",
                (cutoff,),
            )
    chosen[root.name] = (relation, before, (cutoff,))
    return chosen


ORDERS = HistoryTrim(
    _orders,
    warnings=(
        (
            "An earlier order and its details go even if the order was refunded "
            "in the retained period."
        ),
        (
            "Some returning customers will count as new. Order counts restart with "
            "retained history, and comparisons against removed years are no longer "
            "supported."
        ),
    ),
)


def _check_zone(sql: SqlClientBase[object], relation: str, zone: ZoneInfo) -> None:
    mismatch: Sequence[Sequence[object]] | None = sql.execute_sql(
        f"select 1 from {relation} where shop_time_zone is distinct from %s limit 1",
        zone.key,
    )
    if mismatch:
        raise TrimTimeZoneMismatch(
            f"The report's shop time zone does not match {zone.key}"
        )


def report(kind: ReportKind) -> HistoryTrim:
    """A report's days before the cutoff, from a shop on the reporting calendar."""
    root = table(kind).name

    def rows(sql: SqlClientBase[object], trim: Trim) -> dict[str, Predicate]:
        if root not in tables(sql, sql.dataset_name):
            return {}
        relation = sql.make_qualified_table_name(root)
        _check_zone(sql, relation, trim.zone)
        return {root: (relation, "day < %s", (trim.cutoff,))}

    def verify_zone(env: Mapping[str, str], trim: Trim) -> None:
        try:
            verify_shop_zone(env, trim.source, trim.zone)
        except ShopifyIngestionError as error:
            raise ValueError(str(error)) from None

    return HistoryTrim(rows, verify_zone)
