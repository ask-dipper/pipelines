"""Loop Returns source declaration for client.yaml."""

import re

from analytics_client_config.options import LoopReturns
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import allowed_audit_slots, refresh
from analytics_client_config.schema import (
    day_schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import (
    MIGRATION_UNIFY_RAW_SCHEMAS,
    SAMPLE_WINDOW,
    SourceDeclaration,
)

LANE = "hourly"
_AUDITS = allowed_audit_slots(LANE, windowed=True)
_SHOP_ID = re.compile(r"gid://shopify/Shop/[0-9]+")


def _parse(source: Reader) -> LoopReturns:
    source.only("shop_id", "history_start", "schedule")
    return LoopReturns(
        source.text("shop_id", _SHOP_ID),
        source.day("history_start"),
        refresh(source, LANE, audits=_AUDITS),
    )


SOURCE = SourceDeclaration(
    name="loop_returns",
    connector="loop_returns",
    lane=LANE,
    parse=_parse,
    schema=object_schema(
        {
            "shop_id": text_schema(
                r"^gid://shopify/Shop/[0-9]+$",
                "The Shopify store the returns belong to, such as gid://shopify/Shop/123.",
            ),
            "history_start": day_schema(
                "The first day of return history, in the reporting time zone."
            ),
            "schedule": schedule_schema(LANE, audits=_AUDITS),
        },
        ("shop_id", "history_start"),
        empty=False,
    ),
    legacy_raw_schemas=((MIGRATION_UNIFY_RAW_SCHEMAS, "loop_return_headers_raw"),),
    sample={"shop_id": "gid://shopify/Shop/1", **SAMPLE_WINDOW},
)
