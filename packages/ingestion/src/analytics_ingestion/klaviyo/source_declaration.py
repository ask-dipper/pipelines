"""Klaviyo connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    SourceDeclaration,
    named_columns,
)

SETTINGS = SettingsFile(
    "klaviyo",
    ("a.klaviyo.com",),
    (
        Field(
            "api_key",
            "Private API key",
            "A private API key with read access, from Settings > API keys.",
            pattern=r"pk_.+",
            rule="a private API key (pk_...)",
        ),
        Field(
            "conversion_metric_id",
            "Conversion metric ID",
            "The metric campaign and flow reports count as a conversion, and "
            "whose events' profiles load. Leave it out to use the account's one "
            "metric named Placed Order.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+",
            rule="a Klaviyo metric id",
        ),
        Field(
            "included_metric_ids",
            "Included metric IDs",
            "Metrics whose events are loaded, comma-separated. Cannot be combined "
            "with excluded_metric_ids. Leave both out to load every event.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo metric ids separated by commas",
        ),
        Field(
            "excluded_metric_ids",
            "Excluded metric IDs",
            "Metrics whose events are not loaded, comma-separated, such as a "
            "bulk sync. Cannot be combined with included_metric_ids. Leave both "
            "out to load every event.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo metric ids separated by commas",
        ),
        Field(
            "excluded_list_ids",
            "Excluded list IDs",
            "Lists whose members are not loaded, comma-separated, such as a "
            "list of every subscriber. The lists themselves still load. "
            "Leave it out to load every list's members.",
            secret=False,
            required=False,
            pattern=r"[A-Za-z0-9]+(,[A-Za-z0-9]+)*",
            rule="Klaviyo list ids separated by commas",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.klaviyo import source as klaviyo

    return {table.name: named_columns(table.columns) for table in klaviyo.TABLES}


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.klaviyo.source import KLAVIYO

    return KLAVIYO


def _flow_reports_declared() -> Declared:
    from analytics_ingestion.klaviyo.reports import FLOW_DAILY

    return {FLOW_DAILY.name: named_columns(FLOW_DAILY.columns)}


def _flow_reports_loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.klaviyo.source import KLAVIYO_FLOW_REPORTS

    return KLAVIYO_FLOW_REPORTS


SOURCES: tuple[SourceDeclaration, ...] = (
    SourceDeclaration(
        name="klaviyo",
        connector="klaviyo",
        settings=SETTINGS,
        loader=_loader,
        declared_columns=_declared,
        # A peak day of events fills one run.
        days_per_run=1,
        max_runtime=timedelta(hours=4),
        incremental=True,
        weekly=frozenset({"segment_members", "profile_ids"}),
        rows="Klaviyo events",
    ),
    SourceDeclaration(
        name="klaviyo_flow_reports",
        connector="klaviyo",
        settings=SETTINGS,
        loader=_flow_reports_loader,
        declared_columns=_flow_reports_declared,
        # Klaviyo allows the flow series report 225 requests a day and 60
        # days a request. A run asks once, so a year of history is 13
        # requests and leaves the rest of the day's to the refreshes.
        days_per_run=30,
        rows="Klaviyo flow figures",
    ),
)
