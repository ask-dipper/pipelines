"""A source imports no orchestrator (ADR 0058): any scheduler can call its
``load``, and the Dagster code in this package is one consumer of it.

Every package under ``analytics_ingestion`` is held to this, so a new source
is checked without being listed, except the reference consumer itself and
the sources that have not moved to ADR 0058 yet."""

import pkgutil
import subprocess
import sys

import pytest

import analytics_ingestion

# The reference Dagster consumer: its definitions and the kit it builds on.
CONSUMER = {"definitions", "defs", "kit"}
# Sources still on the older kit, which imports Dagster; each leaves this
# list in the pull request that moves it.
NOT_YET_MOVED = {"ga4", "tiktok_ads"}
# The interface the consumer is built on, held to the rule inside ``kit``.
INTERFACE = ("analytics_ingestion.kit.windowed",)

SOURCES = (
    *INTERFACE,
    *sorted(
        found.name
        for found in pkgutil.iter_modules(
            analytics_ingestion.__path__, "analytics_ingestion."
        )
        if found.name.rsplit(".", 1)[1] not in CONSUMER | NOT_YET_MOVED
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


@pytest.mark.parametrize("module", sorted(NOT_YET_MOVED))
def test_the_list_of_sources_not_yet_moved_is_current(module: str) -> None:
    """A source that no longer imports Dagster leaves ``NOT_YET_MOVED``,
    so the check above covers it."""
    assert orchestrators(f"analytics_ingestion.{module}") != "[]"
