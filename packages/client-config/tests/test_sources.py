"""Source declarations in client-config/sources/ drive parsing without shared lists."""

from dataclasses import replace
from datetime import date

import pytest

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


def test_a_two_source_connector_is_in_connection_connectors() -> None:
    a = replace(
        windowed_source("erp_orders", "daily", "First day.", connector="erp"),
        takes_connections=True,
    )
    b = replace(
        windowed_source("erp_inventory", "daily", "First day.", connector="erp"),
        takes_connections=True,
    )
    registry = SourceRegistry.from_declarations([a, b])
    assert registry.connection_connectors == frozenset({"erp"})
    assert registry.connection_sources == ("erp_inventory", "erp_orders")

    mixed = windowed_source("erp_items", "daily", "First day.", connector="erp")
    with pytest.raises(ValueError, match="takes named connections"):
        _ = SourceRegistry.from_declarations([a, mixed])
