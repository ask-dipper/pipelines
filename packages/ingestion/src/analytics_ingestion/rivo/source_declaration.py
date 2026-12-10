"""Rivo connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.reads import Reads
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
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

    return {spec.name: spec.columns() for spec in rivo_tables.SPECS}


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
    reads=(Reads(frozenset({"points_events"}), weekly_days=35),),
    rows="Rivo loyalty tables",
)
