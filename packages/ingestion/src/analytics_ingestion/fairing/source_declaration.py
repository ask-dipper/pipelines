"""Fairing connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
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


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.fairing.source import FAIRING

    return FAIRING


SOURCE = SourceDeclaration(
    name="fairing",
    connector="fairing",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
)
