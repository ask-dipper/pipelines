"""A source imports no orchestrator (ADR 0058) and no other connector (ADR 0070):
any scheduler can call its ``load``, and the Dagster code in this package is one
consumer of it.

Every package under ``analytics_ingestion`` is held to this, so a new source
is checked without being listed, except the reference consumer itself."""

import ast
import pkgutil
import subprocess
import sys
from pathlib import Path

import pytest
from analytics_client_config import CONNECTORS

import analytics_ingestion

# The reference Dagster consumer: its definitions and the kit it builds on.
CONSUMER = {"definitions", "defs", "kit"}
# The interface the consumer is built on, held to the rule inside ``kit``.
INTERFACE = ("analytics_ingestion.kit.windowed",)
# Shared subpackages a connector folder is allowed to import from.
ALLOWED_SHARED = frozenset({"kit", "registry"})

SOURCES = (
    *INTERFACE,
    *sorted(
        found.name
        for found in pkgutil.iter_modules(
            analytics_ingestion.__path__, "analytics_ingestion."
        )
        if found.name.rsplit(".", 1)[1] not in CONSUMER
    ),
)


def orchestrators(module: str) -> str:
    """The orchestrators importing ``module`` and its submodules loads, in a
    fresh interpreter."""
    probe = (
        "import importlib, pkgutil, sys\n"
        f"root = importlib.import_module({module!r})\n"
        "for found in pkgutil.walk_packages(getattr(root, '__path__', []), "
        "root.__name__ + '.'):\n"
        "    _ = importlib.import_module(found.name)\n"
        "print(sorted({name.split('.')[0] for name in sys.modules} "
        "& {'dagster', 'airflow', 'prefect'}))\n"
    )
    found = subprocess.run(
        [sys.executable, "-c", probe], capture_output=True, text=True, check=True
    )
    return found.stdout.strip()


@pytest.mark.parametrize("module", SOURCES)
def test_a_source_imports_no_orchestrator(module: str) -> None:
    assert orchestrators(module) == "[]"


def test_connectors_do_not_import_other_connectors_or_defs() -> None:
    """Connector folders stay isolated from each other and from ``defs/``."""
    root = Path(analytics_ingestion.__file__).parent
    violations: list[str] = []
    for connector in sorted(set(CONNECTORS.values())):
        folder = root / connector
        allowed = ALLOWED_SHARED | {connector}
        for path in sorted(folder.rglob("*.py")):
            tree = ast.parse(path.read_text(), filename=str(path))
            for node in ast.walk(tree):
                imported: list[str] = []
                if isinstance(node, ast.Import):
                    imported = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported = [node.module]
                for mod in imported:
                    if mod.startswith("analytics_ingestion."):
                        sub = mod.split(".")[1]
                        if sub not in allowed:
                            violations.append(f"{path.relative_to(root)} -> {mod}")
    assert violations == [], f"Cross-connector or defs/ imports found: {violations}"
