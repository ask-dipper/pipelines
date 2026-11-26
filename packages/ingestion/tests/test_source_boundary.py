"""A source imports no orchestrator (ADR 0058): any scheduler can call its
``load``, and the Dagster code in this package is one consumer of it."""

import subprocess
import sys

import pytest

# Sources on the ADR 0058 interface, and the interface itself.
SOURCES = (
    "analytics_ingestion.kit.windowed",
    "analytics_ingestion.bigquery",
    "analytics_ingestion.fairing",
    "analytics_ingestion.google_sheets",
    "analytics_ingestion.gorgias",
    "analytics_ingestion.impact_radius",
    "analytics_ingestion.klaviyo",
    "analytics_ingestion.loop_returns",
    "analytics_ingestion.meta_ads",
    "analytics_ingestion.okendo",
    "analytics_ingestion.roster",
    "analytics_ingestion.veracore",
    "analytics_ingestion.shopify.customer_source",
    "analytics_ingestion.shopify.discount_source",
    "analytics_ingestion.shopify.inventory_source",
    "analytics_ingestion.shopify.order_source",
    "analytics_ingestion.shopify.product_source",
    "analytics_ingestion.shopify.report_source",
    "analytics_ingestion.google_ads",
)


@pytest.mark.parametrize("module", SOURCES)
def test_a_source_imports_no_orchestrator(module: str) -> None:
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
    assert found.stdout.strip() == "[]"
