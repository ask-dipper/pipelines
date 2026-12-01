"""Ingestion's discovered source declarations agree with client-config (ADR 0070)."""

from analytics_client_config import (
    CONNECTORS,
    HISTORY_TRIM_SOURCES,
    SOURCE_NAMES,
)

from analytics_ingestion.registry import default_registry


def test_ingestion_declarations_match_client_config_sources() -> None:
    registry = default_registry()
    assert tuple(sorted(registry.declarations)) == SOURCE_NAMES
    assert {
        name: decl.connector for name, decl in registry.declarations.items()
    } == dict(CONNECTORS)
    assert registry.history_trim == HISTORY_TRIM_SOURCES
    assert (set(registry.declared) | set(registry.inferred)) == set(SOURCE_NAMES)
    assert set(registry.declared).isdisjoint(registry.inferred)
