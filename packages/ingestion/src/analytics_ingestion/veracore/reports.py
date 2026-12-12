"""The VeraCore tables read from Dynamic Reporting: stock balances by
warehouse, open backorders and inventory receipts.

No list endpoint has these, so each is one small report: ``POST api/reports``
starts a task, ``GET api/reports/<task>/status`` is asked until it answers
``Done`` and ``GET api/reports/<task>`` returns the rows. Reporting is slow
and refuses a result over 100 MB, so orders and packages stay on the list
endpoints and a report is asked only for a table that stays small.

A report is defined in the VeraCore system and may differ between systems,
so a connection's settings file can name another report for a table. A
report's rows are keyed by its headings. A column loads from the first of
its headings a row has, a column's name or its alias, as text; a report
without a ``required`` column fails the read, and any other heading is
dropped, including every name, email and street address. No report gives a
row an ID, so the tables have no key.
"""

import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from typing import cast

import dlt
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.resource import DltResource
from requests import Response

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object, json_text
from analytics_ingestion.kit.redaction import redact
from analytics_ingestion.kit.schema import DECLARED_ONLY, Fields, columns
from analytics_ingestion.kit.settings_file import Value
from analytics_ingestion.veracore.api import error, refuse_errors, session

PATH = "api/reports"
POLL_SECONDS = 2
# How long a report may take before the read fails.
WAIT_SECONDS = 900
# VeraCore's docs list only Processing; a new task answers Created.
WAITING = frozenset({"created", "pending", "processing", "running"})
TOO_LARGE = "request too large"
# A date filter that holds every row a snapshot report can list.
EVER = "01/01/2000"
DAY = timedelta(days=1)
SNAPSHOT_DATE = "_snapshot_date"

# A task request: the report's name and any filters.
Body = dict[str, str | list[dict[str, str]]]
# A column's name, the report headings it loads from, and what it holds.
Column = tuple[str, tuple[str, ...], str]


@dataclass(frozen=True)
class Report:
    """One Dynamic Reporting report and the table it loads."""

    name: str
    # The settings field that names the report, and the report read when
    # the field is unset; None reads nothing until it is set.
    setting: str
    default: str | None
    description: str
    listed: tuple[Column, ...]
    required: frozenset[str]
    # The report's date filter. A windowed table sends the window's days
    # through it, a snapshot every day there is.
    date_filter: str | None = None
    window_field: str | None = None
    # Whether a snapshot keeps one copy per day, stamped ``_snapshot_date``,
    # where a read replaces only its own day's copy.
    daily: bool = False

    @property
    def fields(self) -> Fields:
        return {name: ("text", about) for name, _, about in self.listed}

    @property
    def manifest(self) -> windowed.Table:
        return windowed.Table(self.name, (), self.window_field, self.description)

    @property
    def merge_key(self) -> str | None:
        """The column whose values a read replaces the rows of; None for a
        table replaced whole."""
        return SNAPSHOT_DATE if self.daily else self.window_field

    def columns(self) -> TTableSchemaColumns:
        found = columns(self.fields)
        if self.daily:
            found[SNAPSHOT_DATE] = {
                "name": SNAPSHOT_DATE,
                "data_type": "date",
                "nullable": False,
                "description": (
                    "The day this copy was read, in the reporting time zone."
                ),
            }
        return found

    def body(self, report: str, start: datetime, end: datetime) -> Body:
        """The task request. VeraCore filters whole days in the server's
        time zone, so a window is asked a day wider on each side."""
        if self.date_filter is None:
            return {"reportName": report}
        first, last = start - DAY, end + DAY
        days = {
            "filterColumnName": self.date_filter,
            "startDate": EVER if self.window_field is None else _day(first),
            "endDate": _day(last),
        }
        return {"reportName": report, "filterCriteria": [days]}

    def row(self, report: str, found: object) -> dict[str, object]:
        record = json_object(found)
        if record is None:
            raise ValueError(f"VeraCore report {report!r} returned a malformed row")
        row: dict[str, object] = {}
        for name, headings, _ in self.listed:
            held = [heading for heading in headings if heading in record]
            if not held and name in self.required:
                raise ValueError(
                    f"VeraCore report {report!r} has no column {headings[0]!r}"
                )
            row[name] = json_text(record[held[0]]) if held else None
        return row


@dataclass(frozen=True)
class Api:
    """One signed-in VeraCore system."""

    base_url: str
    token: str = field(repr=False)

    def ask(self, path: str, body: Body | None = None) -> object:
        """A GET of ``path``, or a POST of ``body`` to it."""
        http = session().session
        headers = {"Authorization": f"Bearer {self.token}"}
        if body is None:
            response = http.get(self.base_url + path, headers=headers)
        else:
            response = http.post(self.base_url + path, json=body, headers=headers)
        if not response.ok:
            detail = (
                f"VeraCore {response.request.path_url} failed: "
                f"{_reason(response) or f'HTTP {response.status_code}'}"
            )
            raise ValueError(redact(detail, [self.token]))
        return cast(object, refuse_errors(response).json())


@dataclass(frozen=True)
class Asked:
    """One read: the connection's settings, its window and the day the
    window ends in the reporting time zone."""

    settings: Mapping[str, Value] = field(repr=False)
    window: tuple[datetime, datetime]
    day: date


def resource(report: Report, api: Api, asked: Asked) -> DltResource:
    """``report``'s table for one read. A snapshot report replaces it, or
    its day's copy when it keeps one per day; a windowed one replaces the
    rows of every time the window's days list, as packages are."""
    named = asked.settings.get(report.setting, report.default)
    stamp = {SNAPSHOT_DATE: asked.day} if report.daily else {}

    def rows() -> Iterator[object]:
        # A report with no rows, or none named, still leaves its table.
        yield dlt.mark.materialize_table_schema()
        if isinstance(named, str):
            for found in run(api, report.body(named, *asked.window)):
                yield {**report.row(named, found), **stamp}

    made = dlt.resource(
        rows,
        name=report.name,
        write_disposition="replace"
        if report.merge_key is None
        else {"disposition": "merge", "strategy": "delete-insert"},
        columns=report.columns(),
        schema_contract=DECLARED_ONLY,
    )
    if report.merge_key is not None:
        made.apply_hints(merge_key=report.merge_key)
    return made


def run(api: Api, body: Body) -> list[object]:
    """The rows of one report, waited for until it is done."""
    name = body["reportName"]
    started = api.ask(PATH, body)
    task = _named(started, "TaskId")
    if not task:
        raise ValueError(f"VeraCore report {name!r} started no task")
    for _ in range(WAIT_SECONDS // POLL_SECONDS):
        status = _named(api.ask(f"{PATH}/{task}/status"), "Status")
        if status.lower() == "done":
            result = json_object(api.ask(f"{PATH}/{task}"))
            data = None if result is None else result.get("Data")
            if not isinstance(data, list):
                raise ValueError(f"VeraCore report {name!r} returned no rows list")
            return cast(list[object], data)
        if status.lower() == TOO_LARGE:
            raise ValueError(
                f"VeraCore report {name!r} is over VeraCore's 100 MB limit"
            )
        if status.lower() not in WAITING:
            safe_status = redact(status, [api.token])
            raise ValueError(
                f"VeraCore report {name!r} answered status {safe_status!r}"
            )
        time.sleep(POLL_SECONDS)
    raise ValueError(
        f"VeraCore report {name!r} was not done after {WAIT_SECONDS} seconds"
    )


def _named(answer: object, key: str) -> str:
    """A task ID or status, which VeraCore sends bare or under ``key``."""
    holder = json_object(answer)
    if holder is not None:
        answer = holder.get(key) or holder.get(key[0].lower() + key[1:])
    return "" if answer is None else str(answer)


def _reason(response: Response) -> object:
    """VeraCore's own ``Error`` in a failed response, when it sent one."""
    try:
        return error(response)
    except ValueError:
        return None


def _day(moment: datetime) -> str:
    return moment.strftime("%m/%d/%Y")
