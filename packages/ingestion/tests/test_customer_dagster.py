"""Customers in the reference Dagster consumer: one asset per table,
customers partitioned by the day they were updated."""

from __future__ import annotations

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify import customer_source as shopify_customers
from analytics_ingestion.shopify.customer_model import ApprovedMetafields
from analytics_ingestion.shopify.customer_source import windowed
from tests.client_files import client
from tests.customer_fakes import FakeCustomerShop, customer, metafield
from tests.duckdb_reads import raw_rows
from tests.no_sleep import no_sleep
from tests.source_environment import write_settings

JOB_NAME = "shopify_customers_load"

LISTED = (
    "sources:\n  shopify_customers:\n    history_start: 2026-09-01\n"
    "    approved_metafields: [{namespace: custom, key: birthday}]\n"
)


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """The customers' definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(
        client(monkeypatch, tmp_path, body), env, sources=("shopify_customers",)
    )


def test_a_run_of_one_day_loads_that_days_customers_with_approved_metafields(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1, metafields=[metafield(1), metafield(2, key="secret")]))
    shop.add(customer(2, updated="2026-10-02T00:30:00Z"))
    passed: list[tuple[bool, ApprovedMetafields]] = []

    def fake(
        collect_tax_id: bool, approved_metafields: ApprovedMetafields
    ) -> WindowedSource:
        passed.append((collect_tax_id, approved_metafields))
        return windowed(
            collect_tax_id, approved_metafields, transport=shop, sleeper=no_sleep
        )

    monkeypatch.setattr(shopify_customers, "windowed", fake)
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(instance=instance, partition_key="2026-10-01")

    assert result.success
    assert passed == [(False, frozenset({("custom", "birthday")}))]
    counts = {
        found.asset_key.path[-1]: found.metadata["dagster/row_count"].value
        for found in (
            event.materialization for event in result.get_asset_materialization_events()
        )
    }
    assert counts["customers"] == 1
    assert counts["customer_ids"] == 2
    database = tmp_path / "state/shopify_customers/local/shopify_customers.duckdb"
    assert raw_rows(
        database, "select key from raw_shopify_customers.customers__metafields"
    ) == [("birthday",)]
