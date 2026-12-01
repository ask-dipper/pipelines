"""Postscript connector declaration for ingestion."""

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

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


SOURCE = SourceDeclaration(
    name="postscript",
    connector="postscript",
    settings=SETTINGS,
    declared_columns=_declared,
)
