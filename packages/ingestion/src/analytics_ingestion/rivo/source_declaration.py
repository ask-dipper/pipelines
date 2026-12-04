"""Rivo connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    ScheduleDescriptions,
    SourceDeclaration,
)

SETTINGS = SettingsFile(
    "rivo",
    ("developer-api.rivo.io",),
    (
        Field(
            "api_key",
            "REST API key",
            "The shop's Rivo REST API key, from Rivo's Integrations page.",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.rivo import tables as rivo_tables

    return {
        spec.name: columns(spec.fields, rivo_tables.KEY) for spec in rivo_tables.SPECS
    }


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.rivo.source import RIVO

    return RIVO


SOURCE = SourceDeclaration(
    name="rivo",
    connector="rivo",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=3,
    max_runtime=timedelta(hours=2),
    weekly_rereads={"points_events": 35},
    schedule_descriptions=ScheduleDescriptions(
        refresh="Read today and the last 3 days of Rivo loyalty tables.",
        weekly_audit="Reread the last 35 days of Rivo points events every Sunday.",
    ),
)
