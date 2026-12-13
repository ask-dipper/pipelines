"""Ingestion's discovered source declarations agree with client-config (ADR 0070)."""

from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

import dlt
import pytest
from analytics_client_config import (
    CONNECTORS,
    HISTORY_TRIM_SOURCES,
    SOURCE_NAMES,
    ClientConfig,
    Windowed,
    parse,
)
from analytics_client_config.run_tags import DATASET
from analytics_client_config.sources import SourceRegistry, windowed_source
from dlt.extract.source import DltSource

from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.registry import (
    IngestionRegistry,
    SourceDeclaration,
    default_registry,
)
from tests.source_environment import write_environment


def test_ingestion_declarations_match_client_config_sources() -> None:
    registry = default_registry()
    assert tuple(sorted(registry.declarations)) == SOURCE_NAMES
    assert {
        name: decl.connector for name, decl in registry.declarations.items()
    } == dict(CONNECTORS)
    assert {
        name for name, decl in registry.declarations.items() if decl.history_trim
    } == HISTORY_TRIM_SOURCES
    assert (set(registry.declared) | set(registry.inferred)) == set(SOURCE_NAMES)
    assert set(registry.declared).isdisjoint(registry.inferred)


def test_two_source_connection_connector_shares_settings_file_and_separates_datasets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two connection sources under one connector read ``<connector>_<name>.json``
    and load ``raw_<source>_<name>`` (ADR 0069)."""
    fake_a = replace(
        windowed_source("fake_a", "daily", "First day.", connector="fake"),
        takes_connections=True,
    )
    fake_b = replace(
        windowed_source("fake_b", "daily", "First day.", connector="fake"),
        takes_connections=True,
    )
    config_registry = SourceRegistry.from_declarations((fake_a, fake_b))
    assert config_registry.connection_connectors == frozenset({"fake"})
    assert config_registry.connection_sources == ("fake_a", "fake_b")

    config = parse(
        "version: 1\n"
        "client: acme\n"
        "reporting_time_zone: America/New_York\n"
        "warehouse: snowflake\n"
        "sources:\n"
        "  fake_a:\n"
        "    acme: {history_start: 2025-01-01}\n"
        "  fake_b:\n"
        "    acme: {history_start: 2025-01-01}\n",
        "client.yaml",
        registry=config_registry,
    )
    assert config.sources.connections_of(fake_a) == {
        "acme": Windowed(date(2025, 1, 1), None)
    }
    assert config.sources.connections_of(fake_b) == {
        "acme": Windowed(date(2025, 1, 1), None)
    }

    env = write_environment(monkeypatch, tmp_path)
    secrets_dir = Path(env["ANALYTICS_SOURCE_SECRETS_ROOT"])
    _ = (secrets_dir / "fake_acme.json").write_text('{"api_key": "test"}\n')

    @dlt.source
    def _empty() -> list[object]:
        return []

    def _read(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        return _empty()

    def _loader(
        source_name: str,
    ) -> Callable[[ClientConfig, Mapping[str, str], str | None], WindowedSource]:
        def _build(
            _config: ClientConfig,
            _env: Mapping[str, str],
            connection: str | None,
        ) -> WindowedSource:
            assert connection is not None
            full_name = f"{source_name}.{connection}"
            return WindowedSource(
                full_name,
                (Table("rows", ("id",), "updated_at", "Fake rows."),),
                _read,
            )

        return _build

    settings = SettingsFile("Fake", (), ())
    ingestion_registry = IngestionRegistry.from_declarations(
        (
            SourceDeclaration(
                name="fake_a",
                connector="fake",
                settings=settings,
                loader=_loader("fake_a"),
            ),
            SourceDeclaration(
                name="fake_b",
                connector="fake",
                settings=settings,
                loader=_loader("fake_b"),
            ),
        )
    )

    built = build_definitions(config, env, registry=ingestion_registry)
    assert built.resolve_job_def("fake_a_acme_load").tags[DATASET] == "raw_fake_a_acme"
    assert built.resolve_job_def("fake_b_acme_load").tags[DATASET] == "raw_fake_b_acme"

    # A loader returning the other source would write a different dataset.
    wrong = replace(ingestion_registry.declarations["fake_a"], loader=_loader("fake_b"))
    with pytest.raises(ValueError, match=r"fake_a\.acme.*fake_b\.acme"):
        _ = build_definitions(
            config, env, registry=IngestionRegistry.from_declarations((wrong,))
        )

    # Removing the shared <connector>_<connection>.json file fails definition load.
    (secrets_dir / "fake_acme.json").unlink()
    with pytest.raises(ValueError, match="fake_acme.json"):
        _ = build_definitions(config, env, registry=ingestion_registry)
