"""Loop Returns source declaration for client.yaml."""

import re
from dataclasses import dataclass
from datetime import date

from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules
from analytics_client_config.schema import (
    Schema,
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

_SHOP_ID = r"gid://shopify/Shop/[0-9]+"


@dataclass(frozen=True)
class LoopReturns:
    shop_id: str
    # The first day of returns, in the reporting time zone.
    history_start: date
    schedule: Refresh | None


def _parse(source: Reader, rules: Rules) -> LoopReturns:
    source.only("shop_id", "history_start", "schedule")
    return LoopReturns(
        source.text("shop_id", re.compile(_SHOP_ID)),
        source.day("history_start"),
        rules.schedule(source),
    )


def _schema(rules: Rules) -> Schema:
    return object_schema(
        {
            "shop_id": text_schema(
                f"^{_SHOP_ID}$",
                "The Shopify store the returns belong to, such as gid://shopify/Shop/123.",
            ),
            "history_start": day_schema(
                "The first day of return history, in the reporting time zone."
            ),
            "schedule": schedule_schema(rules),
        },
        ("shop_id", "history_start"),
        empty=False,
    )


SOURCE = SourceDeclaration(
    name="loop_returns",
    connector="loop_returns",
    lane="hourly",
    parse=_parse,
    schema=_schema,
    windowed=True,
    legacy_raw_schemas=((MIGRATION_UNIFY_RAW_SCHEMAS, "loop_return_headers_raw"),),
    sample={"shop_id": "gid://shopify/Shop/1", **SAMPLE_WINDOW},
)
