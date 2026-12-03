"""Source declarations in client-config/sources/ drive parsing without shared lists."""

import ast
import importlib
import pkgutil
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import cast

import pytest
import yaml

import analytics_client_config
import analytics_client_config.sources as sources_pkg
from analytics_client_config import (
    CONNECTION_SOURCES,
    CONNECTORS,
    SAMPLE_SOURCES,
    SOURCE_NAMES,
    SourceDeclaration,
    SourceRegistry,
    Windowed,
    parse,
)
from analytics_client_config.sources import windowed_source
from tests.test_config import MINIMAL

# ``snowflake`` is also a warehouse target in ``__init__.py`` (WAREHOUSES).
_ALLOWED_SHARED_LITERALS: dict[str, set[str]] = {
    "__init__.py": {"snowflake"},
}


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


def test_every_declaration_holds_a_sample_the_parser_accepts() -> None:
    """Other packages build a client that lists every source from the samples."""
    config = parse(MINIMAL + yaml.safe_dump({"sources": SAMPLE_SOURCES}))

    assert set(config.sources.enabled) >= {
        name for name in SOURCE_NAMES if name not in CONNECTION_SOURCES
    }
    assert {name.split(".")[0] for name in config.sources.enabled} == set(SOURCE_NAMES)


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


def test_every_sources_module_exports_declarations_for_its_connector() -> None:
    """No module under ``sources/`` is silently ignored by discovery (ADR 0070)."""
    for info in sorted(
        pkgutil.iter_modules(sources_pkg.__path__), key=lambda item: item.name
    ):
        if info.name.startswith("_"):
            continue
        module = importlib.import_module(f"analytics_client_config.sources.{info.name}")
        if hasattr(module, "SOURCES"):
            items = tuple(cast(tuple[object, ...], module.SOURCES))
        elif hasattr(module, "SOURCE"):
            items = (cast(object, module.SOURCE),)
        else:
            pytest.fail(f"sources/{info.name}.py must export SOURCE or SOURCES")
        assert items, f"sources/{info.name}.py exported no declarations"
        for item in items:
            assert isinstance(item, SourceDeclaration)
            assert item.connector == info.name, (
                f"sources/{info.name}.py declared connector {item.connector!r}"
            )


def test_shared_modules_do_not_name_sources_or_connectors() -> None:
    """Shared client-config modules stay source-agnostic (ADR 0070)."""
    root = Path(analytics_client_config.__file__).parent
    names = set(SOURCE_NAMES) | set(CONNECTORS.values())
    found: dict[str, list[str]] = {}
    for path in sorted(root.rglob("*.py")):
        rel = path.relative_to(root)
        if rel.parts[0] == "sources":
            continue
        tree = ast.parse(path.read_text(), filename=str(path))
        hits = {
            node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value in names
        } - _ALLOWED_SHARED_LITERALS.get(str(rel), set())
        if hits:
            found[str(rel)] = sorted(hits)
    assert found == {}, (
        f"Source or connector literals found in shared client-config modules: {found}"
    )
