"""The warehouse side of a history trim, for any source that supports one
(ADR 0065), without replacing the dataset.

A source supports a trim by declaring a ``HistoryTrim``: which rows lie
before a cutoff, table by table, and how to confirm its calendar. Everything
else is shared: counting those rows, deleting them together with a receipt
in one transaction, and refusing to lower or remove a cutoff a receipt
records. Trims run only on DuckDB and DuckLake.
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time
from zoneinfo import ZoneInfo

from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.coverage import SCHEMA

_RECEIPTS = "source_history_trims"

# A relation, a predicate over it with %s placeholders, and their values.
type Predicate = tuple[str, str, tuple[date | datetime, ...]]


@dataclass(frozen=True)
class Trim:
    """The first retained date and the calendar that defines it."""

    source: str
    cutoff: date
    zone: ZoneInfo

    @property
    def instant(self) -> datetime:
        """The UTC instant the cutoff day starts in ``zone``."""
        return datetime.combine(self.cutoff, time(), self.zone).astimezone(UTC)


def _no_calendar(_env: Mapping[str, str], _trim: Trim) -> None:
    return None


class TrimTimeZoneMismatch(ValueError):
    """The source calendar differs from the trim calendar."""


@dataclass(frozen=True)
class HistoryTrim:
    """What a source supplies for its history to be trimmed.

    ``rows`` names, in deletion order, each table of the source's dataset that
    holds rows before ``trim`` and the predicate that selects them; the SQL
    client is open on that dataset. ``verify_zone`` raises ``ValueError``
    unless the source's calendar is ``trim.zone``, for a source whose days
    the API defines; it runs even when no rows are left to check."""

    rows: Callable[[SqlClientBase[object], Trim], dict[str, Predicate]]
    verify_zone: Callable[[Mapping[str, str], Trim], None] = field(default=_no_calendar)
    warnings: tuple[str, ...] = ()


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
        raise ValueError("History trim requires DuckDB or DuckLake")
    return pipeline.sql_client()


def tables(sql: SqlClientBase[object], dataset: str) -> set[str]:
    """The base tables ``dataset`` holds."""
    found: Sequence[Sequence[object]] | None = sql.execute_sql(
        "select table_name from information_schema.tables "
        "where table_catalog = current_database() and table_schema = %s "
        "and table_type = 'BASE TABLE'",
        dataset,
    )
    return {str(row[0]) for row in found or ()}


def _counts(
    sql: SqlClientBase[object], relations: Mapping[str, Predicate]
) -> dict[str, int]:
    counts: dict[str, int] = {}
    for table_name, (relation, predicate, params) in relations.items():
        result: Sequence[Sequence[object]] | None = sql.execute_sql(
            f"select count(*) from {relation} where {predicate}", *params
        )
        if not result or type(result[0][0]) is not int:
            raise ValueError(f"Could not count rows to trim from {table_name}")
        counts[table_name] = int(str(result[0][0]))
    return counts


def _delete(
    sql: SqlClientBase[object],
    relations: Mapping[str, Predicate],
    counts: Mapping[str, int],
) -> None:
    for name, (relation, predicate, params) in relations.items():
        if counts[name]:
            _ = sql.execute_sql(f"delete from {relation} where {predicate}", *params)


def preview_trim(
    pipeline: Pipeline, trim: Trim, support: HistoryTrim
) -> dict[str, int]:
    """Count what would be deleted without persisting warehouse changes."""
    with _client(pipeline) as sql:
        _check_floor(sql, trim.source, trim.cutoff)
        return _counts(sql, support.rows(sql, trim))


def _receipt_table(sql: SqlClientBase[object]) -> str | None:
    if _RECEIPTS not in tables(sql, SCHEMA):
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
    support: HistoryTrim,
    confirmation: ConfirmedTrim,
) -> Receipt:
    """Delete the reviewed rows and commit the receipt together, or neither."""
    if pipeline.has_pending_data:
        raise ValueError("A pending dlt package must finish before trimming history")
    with _client(pipeline) as sql, sql.begin_transaction():
        _check_floor(sql, trim.source, trim.cutoff)
        if completed := _receipt_rows(sql, trim):
            return completed
        relations = support.rows(sql, trim)
        counts = _counts(sql, relations)
        if counts != confirmation.counts:
            raise ValueError(
                "The preview's row counts changed; preview this trim again"
            )
        _delete(sql, relations, counts)
        receipt = Receipt(confirmation.run_id, counts, confirmation.revision)
        _record(sql, trim, receipt)
        return receipt
