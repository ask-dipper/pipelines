"""Postscript connector declaration for ingestion."""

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
    "postscript",
    ("api.postscript.io",),
    (
        Field(
            "api_key",
            "Private API key",
            "The shop's Postscript private API key, sk_..., from Settings > API.",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.postscript import source as postscript

    return {
        postscript.SUBSCRIBERS: columns(postscript.SUBSCRIBER_FIELDS, postscript.KEY),
        postscript.SUBSCRIBER_IDS: columns(
            postscript.SUBSCRIBER_ID_FIELDS, postscript.KEY
        ),
        postscript.KEYWORDS: columns(postscript.KEYWORD_FIELDS, postscript.KEY),
    }


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.postscript.source import POSTSCRIPT

    return POSTSCRIPT


SOURCE = SourceDeclaration(
    name="postscript",
    connector="postscript",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    max_runtime=timedelta(hours=4),
    weekly=frozenset({"subscriber_ids"}),
    schedule_descriptions=ScheduleDescriptions(
        refresh="Read today and yesterday of Postscript subscribers and keywords.",
        weekly_audit="Reload Postscript subscriber IDs every Sunday.",
    ),
)
