"""Extensiv named-connection declaration for client.yaml: one block per
warehouse account, by connection name."""

import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from analytics_client_config.options import ExtensivConnection
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import allowed_audit_slots, refresh
from analytics_client_config.schema import (
    day_schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import SAMPLE_WINDOW, SourceDeclaration

LANE = "daily"
_AUDITS = allowed_audit_slots(LANE, windowed=True)
_ID = r"[1-9][0-9]*"
_ID_PATTERN = re.compile(_ID)
_SETTINGS = ("customer_id", "facility_id", "time_zone", "history_start", "schedule")


def _parse(source: Reader) -> ExtensivConnection:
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
        schedule=refresh(source, LANE, audits=_AUDITS),
    )


SOURCE = SourceDeclaration(
    name="extensiv",
    connector="extensiv",
    lane=LANE,
    parse=_parse,
    schema=object_schema(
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
            "schedule": schedule_schema(LANE, audits=_AUDITS),
        },
        ("customer_id", "facility_id", "time_zone", "history_start"),
        empty=False,
    ),
    takes_connections=True,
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
