"""Source declarations in client-config/sources/ drive parsing without shared lists."""

from datetime import date

from analytics_client_config import SourceRegistry, Windowed, parse
from analytics_client_config.sources import windowed_source
from tests.test_config import MINIMAL


def test_a_new_declaration_is_parsed_without_editing_shared_code() -> None:
    example = windowed_source("example_api", "daily", "The first day of example data.")
    registry = SourceRegistry.from_declarations([example])
    config = parse(
        MINIMAL + "sources:\n  example_api: {history_start: 2025-05-01}\n",
        registry=registry,
    )
    assert config.sources.enabled == ("example_api",)
    assert config.sources.get(example) == Windowed(date(2025, 5, 1), None)
    assert registry.connectors == {"example_api": "example_api"}
    assert "sources.example_api" in registry.blocks
