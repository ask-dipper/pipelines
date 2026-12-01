"""Loop Returns connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

SETTINGS = SettingsFile(
    "loop_returns",
    ("api.loopreturns.com",),
    (
        Field(
            "api_key",
            "API key",
            "A Loop API key with the Returns scope, from Developers > API keys.",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.loop_returns import source as loop_returns

    return {loop_returns.RETURNS_TABLE: loop_returns.column_hints()}


SOURCE = SourceDeclaration(
    name="loop_returns",
    connector="loop_returns",
    settings=SETTINGS,
    declared_columns=_declared,
)
