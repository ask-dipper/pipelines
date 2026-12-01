"""Fairing connector declaration for ingestion."""

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

SETTINGS = SettingsFile(
    "fairing",
    ("app.fairing.co",),
    (Field("api_key", "API key", "A Fairing API key, from Settings > API."),),
)


def _declared() -> Declared:
    from analytics_ingestion.fairing import source as fairing

    return {
        fairing.RESPONSES: columns(fairing.RESPONSE_FIELDS, fairing.KEY),
        fairing.RESPONSE_IDS: columns(fairing.RESPONSE_ID_FIELDS, fairing.KEY),
        fairing.QUESTIONS: columns(fairing.QUESTION_FIELDS, fairing.KEY),
    }


SOURCE = SourceDeclaration(
    name="fairing",
    connector="fairing",
    settings=SETTINGS,
    declared_columns=_declared,
)
