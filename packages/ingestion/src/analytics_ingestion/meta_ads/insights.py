"""Meta's ad insights: the request for one day, and its rows.

Each row keeps its fields, the ``video_view`` figure of each video metric
list, and one nested row per action type with a column per attribution
window.
"""

import json
from collections.abc import Callable, Collection, Iterator
from datetime import UTC, date, datetime, time, timedelta
from typing import cast
from zoneinfo import ZoneInfo

from dlt.common.typing import TTableNames
from dlt.extract.hints import TResourceNestedHints, make_hints

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.meta_ads.actions import ACTION, ACTION_LISTS, WINDOWS
from analytics_ingestion.meta_ads.fields import (
    AD_STATUSES,
    BREAKDOWN_FIELDS,
    VIDEO,
    Fields,
)
from analytics_ingestion.meta_ads.graph import Row, keep, record

NOT_REQUESTED = {"date_start", "date_stop", *BREAKDOWN_FIELDS}
# Meta takes about as long to answer an insights page whatever it holds, so
# small pages only multiply the wait. One busy day of a breakdown is
# answered at 1,000 rows a page and refused, with HTTP 500 "Please reduce
# the amount of data", at 2,500 (measured 2026-12-03).
INSIGHTS_PAGE = 500
Pages = Callable[[str, Row], Iterator[list[object]]]


def action_rows(entries: object) -> list[Row]:
    if not isinstance(entries, list):
        return []
    rows: list[Row] = []
    for value in cast(list[object], entries):
        entry = record(value, "an action")
        row: Row = {
            "action_type": entry.get("action_type"),
            "value": entry.get("value"),
        }
        row |= {column: entry.get(window) for window, column in WINDOWS.items()}
        rows.append(row)
    return rows


def video_views(entries: object) -> object:
    """The ``video_view`` figure from one of Meta's video metric lists."""
    if not isinstance(entries, list):
        return None
    for value in cast(list[object], entries):
        entry = record(value, "a video metric")
        if entry.get("action_type") == "video_view":
            return entry.get("value")
    return None


def insight_row(value: object, fields: Fields, lists: Collection[str]) -> Row:
    row = record(value, "an insights row")
    kept = keep(row, fields)
    kept |= {name: video_views(row.get(name)) for name in VIDEO if name in fields}
    return kept | {name: action_rows(row.get(name)) for name in lists}


def insight_params(
    fields: Fields, lists: Collection[str], since: date, until: date
) -> Row:
    """Daily ad-level insights for ``fields``, including archived ads."""
    params: Row = {
        "level": "ad",
        "limit": INSIGHTS_PAGE,
        "time_increment": 1,
        "time_range": json.dumps(
            {"since": since.isoformat(), "until": until.isoformat()}
        ),
        "fields": ",".join(
            # Meta returns dates and breakdown values on each row unasked and
            # rejects them as fields.
            [name for name in fields if name not in NOT_REQUESTED] + sorted(lists)
        ),
        # Insights leave out archived ads unless asked.
        "filtering": json.dumps(
            [{"field": "ad.effective_status", "operator": "IN", "value": AD_STATUSES}]
        ),
    }
    if lists:
        params["action_attribution_windows"] = json.dumps(list(WINDOWS))
    return params


def insight_pages(
    pages: Pages, params: Callable[[date], Row], since: date, until: date
) -> Iterator[list[object]]:
    """Insights pages for each day from ``since`` to ``until``, one request
    a day; Meta answers bigger requests with HTTP 500."""
    day = since
    while day <= until:
        yield from pages("insights", params(day))
        day += timedelta(days=1)


def action_hints(
    lists: Collection[str],
) -> dict[TTableNames, TResourceNestedHints]:
    return {
        name: make_hints(
            columns=columns(ACTION, ("action_type",)),
            additional_table_hints={"description": ACTION_LISTS[name]},
        )
        for name in lists
    }


def complete_account_day_end(
    since: date, until: date, account_zone: str, bound: datetime
) -> datetime | None:
    """UTC end of the latest queried account day in ``[since, until]`` that
    finished on or before ``bound``, or None when none has finished."""
    local = ZoneInfo(account_zone)
    day = min(until, bound.astimezone(local).date())
    while day >= since:
        day_end = datetime.combine(
            day + timedelta(days=1), time(), tzinfo=local
        ).astimezone(UTC)
        if day_end <= bound:
            return day_end
        day -= timedelta(days=1)
    return None
