"""Architectural guardrails for source folders and unified naming (ADRs 0069, 0070)."""

import ast
import importlib
import pkgutil
import re
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import cast

import dlt
import pytest
from analytics_client_config import (
    CONNECTION_SOURCES,
    CONNECTORS,
    SOURCE_NAMES,
    ClientConfig,
    load,
    parse,
)
from analytics_client_config.sources import SourceRegistry, windowed_source
from dlt.extract.source import DltSource

import analytics_ingestion
from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.kit.dagster import DATASET
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.registry import (
    IngestionRegistry,
    SourceDeclaration,
    default_registry,
)
from tests.source_environment import write_environment

_INFRASTRUCTURE_PACKAGES = frozenset({"client_pipes", "defs", "kit"})
# The one shared module that imports a connector: the job that lists a
# spreadsheet's tabs before client.yaml names any (ADR 0068).
_ALLOWED_CONNECTOR_IMPORTS = {"defs/google_sheets_tabs.py": {"google_sheets"}}
_DATASET_ENV_PATTERN = re.compile(r"[A-Z0-9_]+_DATASET")
# Sources whose Dagster definitions have custom orchestration beyond defs/sources.py.
_ALLOWED_DAGSTER_TESTS = frozenset(
    {
        "test_customer_dagster.py",
        "test_meta_ads_dagster.py",
        "test_veracore_dagster.py",
    }
)


def test_shared_modules_do_not_name_sources_or_connectors() -> None:
    """Shared ingestion modules stay source-agnostic (ADR 0070)."""
    root = Path(analytics_ingestion.__file__).parent
    connector_dirs = set(CONNECTORS.values())
    names = set(SOURCE_NAMES) | connector_dirs
    found: dict[str, list[str]] = {}
    for path in sorted(root.rglob("*.py")):
        rel = path.relative_to(root)
        if rel.parts[0] in connector_dirs:
            continue
        tree = ast.parse(path.read_text(), filename=str(path))
        hits = {
            node.value
            for node in ast.walk(tree)
            if isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and node.value in names
        }
        if hits:
            found[str(rel)] = sorted(hits)
    assert found == {}, (
        f"Source or connector literals found in shared ingestion modules: {found}"
    )


def test_shared_modules_import_no_connector() -> None:
    """A source's behaviour, such as its history trim, reaches shared modules
    through its declaration, never an import of its folder (ADR 0070)."""
    root = Path(analytics_ingestion.__file__).parent
    connector_dirs = set(CONNECTORS.values())
    found: dict[str, set[str]] = {}
    for path in sorted(root.rglob("*.py")):
        rel = path.relative_to(root)
        if rel.parts[0] in connector_dirs:
            continue
        imported: set[str] = set()
        for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
            if isinstance(node, ast.ImportFrom) and node.module:
                parts = node.module.split(".")
                if parts[:1] == ["analytics_ingestion"] and len(parts) > 1:
                    imported.add(parts[1])
                elif node.module == "analytics_ingestion":
                    imported.update(alias.name for alias in node.names)
            elif isinstance(node, ast.Import):
                imported.update(
                    alias.name.split(".")[1]
                    for alias in node.names
                    if alias.name.startswith("analytics_ingestion.")
                )
        hits = (imported & connector_dirs) - _ALLOWED_CONNECTOR_IMPORTS.get(
            str(rel), set()
        )
        if hits:
            found[str(rel)] = hits
    assert found == {}


def test_defs_has_no_per_source_load_modules() -> None:
    """Every source's load job is built by ``defs/sources.py``."""
    defs_dir = Path(analytics_ingestion.__file__).parent / "defs"
    names = set(SOURCE_NAMES) | set(CONNECTORS.values())
    offending = sorted(
        path.name for path in defs_dir.glob("*.py") if path.stem in names
    )
    assert offending == [], f"Per-source modules found in defs/: {offending}"


def _dataset_assignments(tree: ast.Module, rel: str) -> list[str]:
    found: list[str] = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            found.extend(
                f"module DATASET constant in {rel}"
                for assign_target in node.targets
                if isinstance(assign_target, ast.Name) and assign_target.id == "DATASET"
            )
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and node.target.id == "DATASET"
        ):
            found.append(f"module DATASET constant in {rel}")
    return found


def test_no_dataset_env_vars_or_hardcoded_dataset_constants() -> None:
    """Raw datasets derive from ``dataset_name(source)`` (ADR 0069)."""
    root = Path(analytics_ingestion.__file__).parent
    violations: list[str] = []
    for path in sorted(root.rglob("*.py")):
        rel = str(path.relative_to(root))
        tree = ast.parse(path.read_text(), filename=str(path))
        if rel != "kit/dagster.py":
            violations.extend(_dataset_assignments(tree, rel))
        violations.extend(
            f"{node.value!r} env var literal in {rel}"
            for node in ast.walk(tree)
            if isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and _DATASET_ENV_PATTERN.fullmatch(node.value)
        )
    assert violations == [], f"Disallowed dataset overrides found: {violations}"


def test_every_connector_package_has_source_declaration() -> None:
    """No connector package under ``analytics_ingestion`` is silently ignored."""
    for info in sorted(
        pkgutil.iter_modules(analytics_ingestion.__path__), key=lambda item: item.name
    ):
        if not info.ispkg or info.name in _INFRASTRUCTURE_PACKAGES:
            continue
        module = importlib.import_module(
            f"analytics_ingestion.{info.name}.source_declaration"
        )
        if hasattr(module, "SOURCES"):
            items = tuple(cast(tuple[SourceDeclaration, ...], module.SOURCES))
        elif hasattr(module, "SOURCE"):
            items = (cast(SourceDeclaration, module.SOURCE),)
        else:
            pytest.fail(
                f"{info.name}/source_declaration.py must export SOURCE or SOURCES"
            )
        assert items, f"{info.name}/source_declaration.py exported no declarations"
        for item in items:
            assert item.connector == info.name, (
                f"{info.name}/source_declaration.py declared "
                f"connector {item.connector!r}"
            )


def test_every_source_pipeline_uses_unified_dataset_and_state_folder(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Every connector's loader uses ``dataset_name`` and ``target_name``."""
    env = write_environment(monkeypatch, tmp_path)
    config = load(env)
    state_root = Path(env["ANALYTICS_INGESTION_STATE_ROOT"])
    registry = default_registry()

    for source_name, decl in registry.declarations.items():
        if source_name in CONNECTION_SOURCES:
            enabled = [
                name
                for name in config.sources.enabled
                if name.startswith(f"{source_name}.")
            ]
            assert enabled, f"No enabled connection fixture for {source_name}"
            full_name = enabled[0]
            connection: str | None = full_name.split(".", 1)[1]
        else:
            full_name = source_name
            connection = None

        windowed = decl.loader(config, env, connection)
        pipeline = windowed.pipeline(env)
        expected_dataset = dataset_name(full_name)
        assert pipeline.dataset_name == expected_dataset, (
            f"{full_name}: pipeline dataset {pipeline.dataset_name!r} "
            f"!= {expected_dataset!r}"
        )
        expected_dir = state_root / target_name(full_name)
        assert Path(pipeline.pipelines_dir).is_relative_to(expected_dir), (
            f"{full_name}: pipeline dir {pipeline.pipelines_dir!r} "
            f"not under {expected_dir}"
        )


def test_synthetic_single_source_builds_definitions_without_shared_edits(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A new single-source connector wires into Dagster via declarations (ADR 0070)."""
    example = windowed_source("example_api", "daily", "First day of example data.")
    config_registry = SourceRegistry.from_declarations((example,))
    config = parse(
        "version: 1\n"
        "client: acme\n"
        "reporting_time_zone: America/New_York\n"
        "warehouse: snowflake\n"
        "sources:\n"
        "  example_api: {history_start: 2025-01-01}\n",
        "client.yaml",
        registry=config_registry,
    )
    env = write_environment(monkeypatch, tmp_path)
    secrets_dir = Path(env["ANALYTICS_SOURCE_SECRETS_ROOT"])
    _ = (secrets_dir / "example_api.json").write_text('{"api_key": "test"}\n')

    @dlt.source
    def _empty() -> list[object]:
        return []

    def _read(_env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        return _empty()

    def _loader(
        _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
    ) -> WindowedSource:
        return WindowedSource(
            "example_api",
            (Table("rows", ("id",), "updated_at", "Example rows."),),
            lambda runtime_env: target(
                runtime_env, target_name("example_api")
            ).source_pipeline(dataset_name("example_api")),
            _read,
        )

    ingestion_registry = IngestionRegistry.from_declarations(
        (
            SourceDeclaration(
                name="example_api",
                connector="example_api",
                settings=SettingsFile("Example API", (), ()),
                loader=_loader,
            ),
        )
    )
    built = build_definitions(config, env, registry=ingestion_registry)
    assert built.resolve_job_def("example_api_load").tags[DATASET] == "raw_example_api"


def test_no_per_source_dagster_test_files() -> None:
    """Generic Dagster wiring is tested centrally, not per source (ADR 0070)."""
    tests_dir = Path(__file__).parent
    found = {path.name for path in tests_dir.glob("test_*_dagster.py")}
    unexpected = sorted(found - _ALLOWED_DAGSTER_TESTS)
    stale = sorted(_ALLOWED_DAGSTER_TESTS - found)
    assert unexpected == [], (
        "Per-source Dagster tests belong in shared kit/defs tests unless the "
        f"source has custom Dagster orchestration: {unexpected}"
    )
    assert stale == [], f"Remove deleted files from _ALLOWED_DAGSTER_TESTS: {stale}"
