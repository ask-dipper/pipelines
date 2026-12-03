"""GA4 connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    DIGITS_PATTERN,
    GOOGLE_TOKEN_HOST,
    Declared,
    SourceDeclaration,
    google_service_account,
)

SETTINGS = SettingsFile(
    "ga4",
    ("analyticsdata.googleapis.com", GOOGLE_TOKEN_HOST),
    (
        Field(
            "property_id",
            "Property ID",
            "The GA4 property's numeric ID, from Admin > Property details.",
            secret=False,
            pattern=DIGITS_PATTERN,
            rule="the numeric property ID, not a measurement ID such as G-XXXX",
        ),
        google_service_account("the property's reports"),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.ga4 import model

    return {
        **{report.table: model.report_columns(report) for report in model.REPORTS},
        model.EVIDENCE_TABLE: model.EVIDENCE_COLUMNS,
        model.DIMENSIONS_TABLE: model.DIMENSIONS_COLUMNS,
        model.METRICS_TABLE: model.METRICS_COLUMNS,
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.ga4.source import windowed

    return windowed(config.reporting_time_zone)


SOURCE = SourceDeclaration(
    name="ga4",
    connector="ga4",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=13,
)
