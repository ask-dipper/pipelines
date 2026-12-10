"""VeraCore named-connection declaration for client.yaml."""

from analytics_client_config.lanes import Lane
from analytics_client_config.options import parse_windowed
from analytics_client_config.schema import windowed_schema
from analytics_client_config.sources import (
    LEGACY_CONNECTION_SCHEMA,
    SAMPLE_WINDOW,
    SourceDeclaration,
)

# A refresh faster than daily reads only the day's orders, packages and
# cancellations, three or so requests; offers and stock wait for the daily
# audit, as VeraCore asks that stock be read once a day.
LANE: Lane = "sub_hourly"

SOURCE = SourceDeclaration(
    name="veracore",
    connector="veracore",
    lane=LANE,
    parse=parse_windowed,
    schema=lambda rules: windowed_schema(
        rules,
        "The first day of warehouse orders, packages and cancellations, in the "
        "reporting time zone.",
    ),
    takes_connections=True,
    legacy_raw_schemas=(LEGACY_CONNECTION_SCHEMA,),
    flat_settings=("history_start", "schedule"),
    windowed=True,
    sample={"oms": SAMPLE_WINDOW},
)
