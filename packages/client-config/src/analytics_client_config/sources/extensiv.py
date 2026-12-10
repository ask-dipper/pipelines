"""Extensiv named-connection declaration for client.yaml: one block per
warehouse account, by connection name."""

import re
from dataclasses import dataclass
from datetime import date
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules
from analytics_client_config.schema import (
    Schema,
    day_schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import SAMPLE_WINDOW, SourceDeclaration

_ID = r"[1-9][0-9]*"
_ID_PATTERN = re.compile(_ID)
_SETTINGS = ("customer_id", "facility_id", "time_zone", "history_start", "schedule")


@dataclass(frozen=True)
class ExtensivConnection:
    """One Extensiv warehouse account: the customer and facility it reads, as
    Extensiv numbers them, and the facility's time zone, which its times are
    written in. ``history_start`` is a day in the reporting time zone."""

    customer_id: str
    facility_id: str
    time_zone: str
    history_start: date
    schedule: Refresh | None


def _parse(source: Reader, rules: Rules) -> ExtensivConnection:
    source.only(*_SETTINGS)
    zone = source.text("time_zone")
    try:
        _ = ZoneInfo(zone)
    except (ZoneInfoNotFoundError, ValueError):
        raise source.error("must be an IANA time zone", "time_zone") from None
    return ExtensivConnection(
        customer_id=source.text("customer_id", _ID_PATTERN),
        facility_id=source.text("facility_id", _ID_PATTERN),
        time_zone=zone,
        history_start=source.day("history_start"),
        schedule=rules.schedule(source),
    )


def _schema(rules: Rules) -> Schema:
    return object_schema(
        {
            "customer_id": text_schema(
                f"^{_ID}$", "The Extensiv customer ID whose orders load, such as 12."
            ),
            "facility_id": text_schema(
                f"^{_ID}$", "The Extensiv facility (warehouse) ID, such as 3."
            ),
            "time_zone": text_schema(
                r"^[A-Za-z0-9_+-]+(/[A-Za-z0-9_+-]+)*$",
                "The facility's IANA time zone, such as America/New_York. "
                "Extensiv writes its times in it.",
            ),
            "history_start": day_schema(
                "The first day of orders and receipts, in the reporting time zone."
            ),
            "schedule": schedule_schema(rules),
        },
        ("customer_id", "facility_id", "time_zone", "history_start"),
        empty=False,
    )


SOURCE = SourceDeclaration(
    name="extensiv",
    connector="extensiv",
    lane="daily",
    parse=_parse,
    schema=_schema,
    takes_connections=True,
    windowed=True,
    flat_settings=_SETTINGS,
    sample={
        "east": {
            "customer_id": "12",
            "facility_id": "3",
            "time_zone": "America/New_York",
            **SAMPLE_WINDOW,
        }
    },
)
