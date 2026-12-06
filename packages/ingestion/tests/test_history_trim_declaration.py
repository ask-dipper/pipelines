"""A source supports a history trim through its two declarations alone: the
load guard acts on its loads, a connection's included, and the trim job
finds its rows, with no shared module naming it."""

from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import date, datetime
from pathlib import Path

import dagster as dg
import dlt
import pytest
from analytics_client_config import ClientConfig, parse
from analytics_client_config.sources import SourceRegistry, report_source
from dlt.destinations.sql_client import SqlClientBase
from dlt.extract.source import DltSource

from analytics_ingestion.defs import source_history_trim, sources
from analytics_ingestion.kit.history_trim import HistoryTrim, Predicate, Trim, tables
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.registry import IngestionRegistry, SourceDeclaration
from tests.client_files import write_client
from tests.source_environment import write_settings

RETAINED = "{history_start: 2026-01-01, retain_from: 2026-01-01}"
LISTED = f"""\
sources:
  example_api: {RETAINED}
  example_db:
    east: {RETAINED}
"""
CONFIG_REGISTRY = SourceRegistry.from_declarations(
    (
        report_source(
            "example_api", "daily", connector="example_api", history_trim=True
        ),
        replace(
            report_source(
                "example_db", "daily", connector="example_db", history_trim=True
            ),
            takes_connections=True,
        ),
    )
)


def _rows(sql: SqlClientBase[object], trim: Trim) -> dict[str, Predicate]:
    if "rows" not in tables(sql, sql.dataset_name):
        return {}
    return {"rows": (sql.make_qualified_table_name("rows"), "day < %s", (trim.cutoff,))}


@dlt.source
def _example() -> Iterator[object]:
    yield dlt.resource([{"id": 1, "day": date(2026, 1, 2)}], name="rows")


def _read(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
    return _example()


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], connection: str | None
) -> WindowedSource:
    name = "example_api" if connection is None else f"example_db.{connection}"
    return WindowedSource(
        name,
        (Table("rows", ("id",), "day", "Example rows."),),
        lambda env: target(env, target_name(name)).source_pipeline(dataset_name(name)),
        _read,
    )


def _declaration(name: str) -> SourceDeclaration:
    return SourceDeclaration(
        name=name,
        connector=name,
        settings=SettingsFile(name, (), ()),
        loader=_loader,
        history_trim=lambda: HistoryTrim(_rows),
    )


REGISTRY = IngestionRegistry.from_declarations(
    (_declaration("example_api"), _declaration("example_db"))
)


def guarded(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[dict[str, WindowedSource], dict[str, str]]:
    """Each source as the definitions hand it to the Dagster consumer, by
    name, and the environment its runs read. The consumer's load itself reads
    client.yaml with the toolkit's sources, which these are not."""
    files = ("example_api", "example_db", "example_db_east")
    env = write_settings(tmp_path, {name: {} for name in files})
    path = write_client(monkeypatch, tmp_path, LISTED)
    env["ANALYTICS_CLIENT_CONFIG"] = str(path)
    built: dict[str, WindowedSource] = {}

    def capture(
        _config: ClientConfig,
        _env: Mapping[str, str],
        source: WindowedSource,
        _: object,
    ) -> dg.Definitions:
        built[source.name] = source
        return dg.Definitions()

    monkeypatch.setattr(sources, "partitioned_capture", capture)
    config = parse(path.read_text(), registry=CONFIG_REGISTRY)
    _ = sources.build_definitions(config, env, registry=REGISTRY)
    return built, env


@pytest.mark.parametrize("name", ["example_api", "example_db.east"])
def test_the_guard_holds_a_trimmable_sources_loads_until_its_trim_commits(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    built, env = guarded(monkeypatch, tmp_path)

    with pytest.raises(dg.Failure, match="history trim is still pending"):
        _ = built[name].pipeline(env)

    _ = write_client(
        monkeypatch, tmp_path, LISTED.replace(", retain_from: 2026-01-01", "")
    )
    with pytest.raises(dg.Failure, match="retention settings changed"):
        _ = built[name].pipeline(env)


def test_the_trim_job_finds_a_sources_rows_from_its_declaration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(source_history_trim, "default_registry", lambda: REGISTRY)

    found, support = source_history_trim.trimmable("example_api")

    assert found is REGISTRY.declarations["example_api"]
    assert support.rows is _rows
    with pytest.raises(ValueError, match="does not support a history trim"):
        _ = source_history_trim.trimmable("shopify_orders")
