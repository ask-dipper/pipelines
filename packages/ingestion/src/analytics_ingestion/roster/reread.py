"""Reread recent Roster attributions and rewards, and record deletions.

A routine run cannot see a field Roster changes without moving
``updatedAt``, or a row Roster deletes. A reread reads the last ``days``
days again: everything older than a day in windows of ``WINDOW_DAYS`` that
leave the cursor alone, then the recent days as a routine read. Every row
it reads gets the reread's start as ``_synced_at``.

A row in those days that the reread did not return is not yet deleted: a
long read skips rows when others move between pages. Each such row is
looked up by id. One that exists is loaded again. One Roster answers 404
for goes into ``deletions`` with the reread's start as ``confirmed_at``,
and stays there however old it gets. Its row stays in its table, and is
deleted while its ``_synced_at`` is before its ``confirmed_at``: if Roster
returns it again, a later read makes it live.

Accepted gap: a row Roster holds that no read has ever returned cannot be
looked up, since its id is unknown. On 2026-11-17 that was about 1 in
10,000 rows of a 30 day reread; later rereads get another chance at them.
"""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import cast

import dlt
import requests

from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.window import split
from analytics_ingestion.roster.source import (
    BASE_URL,
    WINDOW_DAYS,
    Loader,
    Read,
    iso,
    loader,
    session,
)
from analytics_ingestion.roster.tables import (
    ATTRIBUTIONS,
    CONTRACT,
    DELETION_COLUMNS,
    DELETIONS,
    REFERRAL_REWARDS,
    SYNCED_AT,
    Table,
)

# The tables whose rows Roster deletes or changes without moving updatedAt.
# Each has a lookup by id that answers 404 once a row is gone.
TABLES: tuple[Table, ...] = (ATTRIBUTIONS, REFERRAL_REWARDS)
DEFAULT_DAYS = 120


@dataclass(frozen=True)
class Recheck:
    """Looks up the rows a reread begun at ``started`` did not return."""

    roster: Loader
    lookups: requests.Session
    started: datetime

    def unseen(self, table: Table, covers_from: datetime) -> list[int]:
        """Keys of the rows updated since ``covers_from`` that no read of
        this reread returned."""
        with self.roster.writes.pipeline.sql_client() as client:
            # The names come from this package's declarations.
            found = cast(
                Sequence[Sequence[object]] | None,
                client.execute_sql(
                    f"select {table.key_column} from "
                    f"{client.make_qualified_table_name(table.name)} "
                    f"where {table.cursor_column} >= %s and {SYNCED_AT} < %s",
                    iso(covers_from),
                    self.started,
                ),
            )
        return [key for (key,) in found or [] if isinstance(key, int)]

    def look_up(self, table: Table, key: int) -> dict[str, object] | None:
        """The row with ``key`` as Roster holds it now, or None once Roster
        answers that it is gone."""
        response = self.lookups.get(
            f"{BASE_URL}{table.path}/{key}",
            headers={"Authorization": f"Bearer {self.roster.token}"},
        )
        if response.status_code == HTTPStatus.NOT_FOUND:
            return None
        response.raise_for_status()
        body = json_object(cast(object, response.json()))
        if body is None or json_object(body.get("result")) is None:
            raise ValueError(f"Roster {table.path} returned a malformed record")
        return table.row(body["result"], self.started)

    def confirm(self, table: Table, covers_from: datetime) -> tuple[int, list[int]]:
        """Load again each unseen row that exists; return how many, and the
        keys Roster answered were gone."""
        restored: list[dict[str, object]] = []
        deleted: list[int] = []
        for key in self.unseen(table, covers_from):
            row = self.look_up(table, key)
            if row is None:
                deleted.append(key)
            else:
                restored.append(row)
        if restored:

            @dlt.resource(
                name=table.name,
                primary_key=table.key_column,
                write_disposition="merge",
                columns=table.columns(),
                schema_contract=CONTRACT,
            )
            def rows() -> Iterator[dict[str, object]]:
                yield from restored

            _ = self.roster.writes.run(rows())
        return len(restored), deleted


def _record(roster: Loader, deletions: Sequence[Mapping[str, object]]) -> None:
    @dlt.resource(
        name=DELETIONS,
        primary_key=("table_name", "row_key"),
        write_disposition="merge",
        columns=DELETION_COLUMNS,
        schema_contract=CONTRACT,
    )
    def rows() -> Iterator[Mapping[str, object]]:
        yield from deletions

    _ = roster.writes.run(rows())


def reread(
    env: Mapping[str, str], days: int = DEFAULT_DAYS, started: datetime | None = None
) -> Metadata:
    """Reread the last ``days`` days and record the deletions Roster
    confirms. Tests supply ``started``; otherwise the reread starts now."""
    if days < 1:
        raise ValueError("days must be at least 1")
    started = started or datetime.now(UTC)
    roster = loader(env)
    covers_from = started - timedelta(days=days)
    # Rewards updated in the last hours are slow, so the last day is left to
    # the routine read and its small pages.
    windows = split(
        covers_from, started - timedelta(days=1), timedelta(days=WINDOW_DAYS)
    )
    for start, end in windows:
        _ = roster.load(Read(started, start, end), TABLES)
    _ = roster.load(Read(started), TABLES)
    recheck = Recheck(roster, session(), started)
    report: Metadata = {
        "started": iso(started),
        "covers_from": iso(covers_from),
        "windows": len(windows),
    }
    deletions: list[Mapping[str, object]] = []
    for table in TABLES:
        restored, deleted = recheck.confirm(table, covers_from)
        report[f"{table.name}_restored"] = restored
        report[f"{table.name}_deleted"] = len(deleted)
        deletions += [
            {"table_name": table.name, "row_key": key, "confirmed_at": started}
            for key in deleted
        ]
    if deletions:
        _record(roster, deletions)
    return report
