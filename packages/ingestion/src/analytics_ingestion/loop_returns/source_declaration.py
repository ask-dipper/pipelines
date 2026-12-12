"""Loop Returns connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig
from analytics_client_config.sources import loop_returns as loop_returns_config

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    SourceDeclaration,
)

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
    from analytics_ingestion.loop_returns.source import RETURNS

    return {
        RETURNS.name: RETURNS.columns(),
        **{
            f"returns__{child}": RETURNS.nested_columns(child)
            for child in RETURNS.nested
        },
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.loop_returns.source import windowed

    options = config.sources.get(loop_returns_config.SOURCE)
    assert options is not None
    return windowed(options.shop_id)


SOURCE = SourceDeclaration(
    name="loop_returns",
    connector="loop_returns",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    # A page of Loop's list can take over a minute, so a history run reads
    # fewer days than the default.
    days_per_run=2,
    incremental=True,
    rows="Loop returns",
)
