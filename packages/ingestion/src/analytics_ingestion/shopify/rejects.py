"""Rejects of the Shopify load cycle (ADR 0024): a record version that failed
parsing, where a source records them, and which are still open."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.errors import SourceError


@dataclass(frozen=True)
class Reject:
    """A record version that failed parsing at ingestion."""

    record_id: str
    version: datetime
    reason: str


@dataclass(frozen=True)
class RejectLedger:
    """Where a source records rejects and what closes one. ``key`` names the
    record identity in all three tables. A newer loaded version closes a
    reject. So does a confirmed deletion, for a source with a status table, or
    a later complete full sweep of ``entity``, for one with ``sweeps``: that
    sweep read every record, so a record it did not read no longer exists.

    A source that keeps versions names its ``seen`` table: one row per record
    with the hash of the content last read. There a version read whole closes
    a reject, whether or not it loaded as a new version."""

    table: str
    records: str
    key: str
    status_table: str | None = None
    deleted_status: str = ""
    checked_at: str = ""
    # The evidence table of the source's sweeps, and the entity swept.
    sweeps: str | None = None
    entity: str = ""
    seen: str | None = None


def open_rejects(
    pipeline: Pipeline, shop_id: str, ledger: RejectLedger
) -> dict[str, tuple[datetime, datetime]]:
    """Record ID to (newest rejected version, first rejected_at) for rejects
    that no loaded version supersedes and that no later confirmed deletion or
    complete sweep closes. Empty before the first rejects are written."""
    with pipeline.sql_client() as client:

        def exists(table: str) -> bool:
            try:
                client.execute_sql(f"select 1 from {table} where 1 = 0")
            except DestinationUndefinedEntity:
                return False
            return True

        rejects = client.make_qualified_table_name(ledger.table)
        records = client.make_qualified_table_name(ledger.seen or ledger.records)
        key = ledger.key
        resolved = ""
        closing = ""
        # The status or evidence table appears with the first reconciliation
        # or load. Keep the resolution in SQL so its history is not read into
        # memory.
        if ledger.status_table is not None:
            status = client.make_qualified_table_name(ledger.status_table)
            if exists(status):
                closing = ledger.deleted_status
                resolved = f"""and not exists (
                    select 1 from {status} s where s.shop_id = r.shop_id
                    and s.{key} = r.{key} and s.status = %s
                    and s.{ledger.checked_at} >= r.rejected_at)"""
        elif ledger.sweeps is not None:
            sweeps = client.make_qualified_table_name(ledger.sweeps)
            if exists(sweeps):
                closing = ledger.entity
                resolved = f"""and not exists (
                    select 1 from {sweeps} s where s.shop_id = r.shop_id
                    and s.entity = %s and s.is_full_sweep
                    and s.completeness = 'complete'
                    and s.observed_started_at >= r.rejected_at)"""
        arguments = (shop_id, closing) if resolved else (shop_id,)
        # A source that keeps versions has no seen table until it reads a
        # record whole.
        loaded = ""
        if exists(records):
            loaded = f"""and not exists (
                select 1 from {records} c where c.shop_id = r.shop_id
                and c.{key} = r.{key} and c.updated_at >= r.updated_at)"""
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"""select r.{key}, max(r.updated_at), min(r.rejected_at)
                from {rejects} r where r.shop_id = %s {loaded}
                {resolved}
                group by r.{key}""",
                *arguments,
            )
        except DestinationUndefinedEntity:
            return {}
    return {
        str(record_id): (_timestamp(version), _timestamp(first))
        for record_id, version, first in rows or []
    }


def _timestamp(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise SourceError("Open rejects returned a non-timestamp value")
    return value.astimezone(UTC)
