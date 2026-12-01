"""Warehouse side of a Shopify history trim, without replacing the dataset."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from itertools import batched
from zoneinfo import ZoneInfo

from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.coverage import SCHEMA
from analytics_ingestion.kit.windowed import Table
from analytics_ingestion.shopify.order_source import SOURCE, TABLES
from analytics_ingestion.shopify.report_source import midnight, table
from analytics_ingestion.shopify.reports import ReportKind

_REPORTS: dict[str, ReportKind] = {
    "shopify_inventory_history": "inventory_history",
    "shopify_landing_pages": "landing_pages",
    "shopify_sessions": "sessions",
}
_RECEIPTS = "source_history_trims"
_IDS_STAGE = "history_trim_eligible_ids"

type OrderIds = Iterable[tuple[str, str]]
type Predicate = tuple[str, str, tuple[date | datetime, ...]]


def report_kind(source: str) -> ReportKind | None:
    return _REPORTS.get(source)


@dataclass(frozen=True)
class Trim:
    """The first retained date and the calendar that defines it."""

    source: str
    cutoff: date
    zone: ZoneInfo

    @property
    def instant(self) -> datetime:
        return midnight(self.cutoff, self.zone)

    @property
    def root(self) -> Table:
        if self.source == SOURCE:
            return TABLES[0]
        if self.source in _REPORTS:
            return table(_REPORTS[self.source])
        raise ValueError(f"{self.source} does not support trimming history")


@dataclass(frozen=True)
class Receipt:
    """The committed deletion, by run and warehouse table."""

    run_id: str
    counts: dict[str, int]
    revision: str | None = None


@dataclass(frozen=True)
class ConfirmedTrim:
    """The reviewed counts and the run that applies them."""

    counts: Mapping[str, int]
    run_id: str
    revision: str | None = None


def _supported(pipeline: Pipeline) -> bool:
    return pipeline.destination.destination_type.rsplit(".", 1)[-1] in (
        "duckdb",
        "ducklake",
    )


def _client(pipeline: Pipeline) -> SqlClientBase[object]:
    if not _supported(pipeline):
        raise ValueError("Shopify history trim requires DuckDB or DuckLake")
    return pipeline.sql_client()


def _tables(sql: SqlClientBase[object], dataset: str) -> set[str]:
    found: Sequence[Sequence[object]] | None = sql.execute_sql(
        "select table_name from information_schema.tables "
        "where table_catalog = current_database() and table_schema = %s "
        "and table_type = 'BASE TABLE'",
        dataset,
    )
    return {str(row[0]) for row in found or ()}


def _check_zone(sql: SqlClientBase[object], relation: str, zone: ZoneInfo) -> None:
    mismatch: Sequence[Sequence[object]] | None = sql.execute_sql(
        f"select 1 from {relation} where shop_time_zone is distinct from %s limit 1",
        zone.key,
    )
    if mismatch:
        raise ValueError(f"The report's shop time zone does not match {zone.key}")


@dataclass(frozen=True)
class _Selection:
    """Warehouse predicates from the source manifest, in deletion order."""

    relations: dict[str, Predicate]

    @classmethod
    def from_trim(
        cls, sql: SqlClientBase[object], trim: Trim, order_ids: OrderIds | None
    ) -> "_Selection":
        root = trim.root
        names = _tables(sql, sql.dataset_name)
        if trim.source == SOURCE:
            if order_ids is None:
                raise ValueError(
                    "Shopify Orders needs a complete retained order ID list"
                )
            _stage_ids(sql, order_ids)
            return cls(_orders(sql, root, names, trim.instant))
        if root.name not in names:
            return cls({})
        relation = sql.make_qualified_table_name(root.name)
        _check_zone(sql, relation, trim.zone)
        return cls({root.name: (relation, "day < %s", (trim.cutoff,))})

    def counts(self, sql: SqlClientBase[object]) -> dict[str, int]:
        counts: dict[str, int] = {}
        for table_name, (relation, predicate, params) in self.relations.items():
            result: Sequence[Sequence[object]] | None = sql.execute_sql(
                f"select count(*) from {relation} where {predicate}", *params
            )
            if not result or type(result[0][0]) is not int:
                raise ValueError(f"Could not count rows to trim from {table_name}")
            counts[table_name] = int(str(result[0][0]))
        return counts

    def delete(self, sql: SqlClientBase[object], counts: Mapping[str, int]) -> None:
        for name, (relation, predicate, params) in self.relations.items():
            if counts[name]:
                _ = sql.execute_sql(
                    f"delete from {relation} where {predicate}", *params
                )


def _stage_ids(sql: SqlClientBase[object], keys: OrderIds) -> None:
    """Finish the complete upstream listing before trusting absent IDs."""
    _ = sql.execute_sql(
        f"create temporary table {_IDS_STAGE} "
        "(shop_id varchar, order_id varchar, primary key (shop_id, order_id))"
    )
    for batch in batched(keys, 1000):
        values = ", ".join(["(%s, %s)"] * len(batch))
        params = [value for key in batch for value in key]
        _ = sql.execute_sql(f"insert into {_IDS_STAGE} values {values}", *params)


def _orders(
    sql: SqlClientBase[object], root: Table, names: set[str], cutoff: datetime
) -> dict[str, Predicate]:
    chosen: dict[str, Predicate] = {}
    ids = TABLES[1].name
    if ids in names:
        chosen[ids] = (
            sql.make_qualified_table_name(ids),
            f"(shop_id, order_id) not in (select shop_id, order_id from {_IDS_STAGE})",
            (),
        )
    if root.name not in names:
        return chosen
    relation = sql.make_qualified_table_name(root.name)
    before = "coalesce(processed_at, created_at) < %s"
    for child in root.nested:
        if child in names:
            chosen[child] = (
                sql.make_qualified_table_name(child),
                f"_dlt_root_id in (select _dlt_id from {relation} where {before})",
                (cutoff,),
            )
    chosen[root.name] = (relation, before, (cutoff,))
    return chosen


def preview_trim(
    pipeline: Pipeline, trim: Trim, order_ids: OrderIds | None = None
) -> dict[str, int]:
    """Count what would be deleted without persisting warehouse changes."""
    with _client(pipeline) as sql:
        _check_floor(sql, trim.source, trim.cutoff)
        return _Selection.from_trim(sql, trim, order_ids).counts(sql)


def _receipt_table(sql: SqlClientBase[object]) -> str | None:
    if _RECEIPTS not in _tables(sql, SCHEMA):
        return None
    return ".".join(sql.make_qualified_table_name_path(_RECEIPTS, dataset_name=SCHEMA))


def _check_floor(sql: SqlClientBase[object], source: str, cutoff: date | None) -> None:
    relation = _receipt_table(sql)
    if relation is None:
        return
    found: Sequence[Sequence[object]] | None = sql.execute_sql(
        f"select max(retain_from) from {relation} where source = %s", source
    )
    floor = found[0][0] if found else None
    if floor is None:
        return
    if not isinstance(floor, date):
        raise ValueError("The applied retention cutoff is not a date")
    if cutoff is None or cutoff < floor:
        raise ValueError(
            f"Cannot lower or remove the already applied cutoff of {floor}"
        )


def check_applied_floor(pipeline: Pipeline, source: str, cutoff: date | None) -> None:
    """Even a newly loaded definition must honor this source's warehouse receipts."""
    if _supported(pipeline):
        with _client(pipeline) as sql:
            _check_floor(sql, source, cutoff)


def _receipt_rows(sql: SqlClientBase[object], trim: Trim) -> Receipt | None:
    relation = _receipt_table(sql)
    if relation is None:
        return None
    found: Sequence[Sequence[object]] | None = sql.execute_sql(
        f"select run_id, raw_table, rows_removed, revision from {relation} "
        "where source = %s and retain_from = %s and reporting_time_zone = %s",
        trim.source,
        trim.cutoff,
        trim.zone.key,
    )
    if not found:
        return None
    run, _, _, revision = found[0]
    return Receipt(
        str(run),
        {str(name): int(str(count)) for _, name, count, _ in found if name is not None},
        str(revision) if revision is not None else None,
    )


def committed_trim(pipeline: Pipeline, trim: Trim) -> Receipt | None:
    """The warehouse receipt if the deletion committed, even if its run failed."""
    with _client(pipeline) as sql:
        _check_floor(sql, trim.source, trim.cutoff)
        return _receipt_rows(sql, trim)


def _record(sql: SqlClientBase[object], trim: Trim, receipt: Receipt) -> None:
    with sql.with_alternative_dataset_name(SCHEMA):
        schema = sql.fully_qualified_dataset_name()
        relation = sql.make_qualified_table_name(_RECEIPTS)
    _ = sql.execute_sql(f"create schema if not exists {schema}")
    _ = sql.execute_sql(
        f"create table if not exists {relation} (source varchar not null, "
        "retain_from date not null, reporting_time_zone varchar not null, "
        "run_id varchar not null, raw_table varchar, rows_removed bigint not null, "
        "revision varchar, "
        "recorded_at timestamptz not null)"
    )
    for name, count in (receipt.counts or {None: 0}).items():
        _ = sql.execute_sql(
            f"insert into {relation} "
            "values (%s, %s, %s, %s, %s, %s, %s, current_timestamp)",
            trim.source,
            trim.cutoff,
            trim.zone.key,
            receipt.run_id,
            name,
            count,
            receipt.revision,
        )


def apply_trim(
    pipeline: Pipeline,
    trim: Trim,
    confirmation: ConfirmedTrim,
    order_ids: OrderIds | None = None,
) -> Receipt:
    """Delete the reviewed rows and commit the receipt together, or neither."""
    if pipeline.has_pending_data:
        raise ValueError("A pending dlt package must finish before trimming history")
    with _client(pipeline) as sql, sql.begin_transaction():
        _check_floor(sql, trim.source, trim.cutoff)
        if completed := _receipt_rows(sql, trim):
            return completed
        selection = _Selection.from_trim(sql, trim, order_ids)
        counts = selection.counts(sql)
        if counts != confirmation.counts:
            raise ValueError(
                "The preview's row counts changed; preview this trim again"
            )
        selection.delete(sql, counts)
        receipt = Receipt(confirmation.run_id, counts, confirmation.revision)
        _record(sql, trim, receipt)
        return receipt
