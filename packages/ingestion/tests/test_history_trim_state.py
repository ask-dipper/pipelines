"""Stale or pending Dagster definitions may not write trimmed data back."""

from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import build_definitions
from analytics_ingestion.kit.history_trim import (
    ConfirmedTrim,
    Trim,
    apply_trim,
    preview_trim,
)
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.kit.windowed import pipeline as windowed_pipeline
from analytics_ingestion.shopify import order_source
from analytics_ingestion.shopify.history_trim import ORDERS
from analytics_ingestion.shopify.order_source import windowed
from tests.client_files import client
from tests.no_sleep import no_sleep
from tests.shopify_fakes import FakeShop, order
from tests.source_environment import write_settings
from tests.test_order_source import rows, run

JOB_NAME = "shopify_orders_load"
LISTED = "sources:\n  shopify_orders:\n    history_start: 2026-09-01\n"


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """The orders' definitions, with the process environment a run reads."""
    env = write_settings(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(
        client(monkeypatch, tmp_path, body), env, sources=("shopify_orders",)
    )


def test_a_queued_load_checks_the_committed_cutoff_and_receipt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    shop.add(order(2, created="2026-01-01T00:00:00Z"))
    _ = run(tmp_path, shop)

    def fake(*, retain_from: datetime | None = None) -> WindowedSource:
        return windowed(transport=shop, sleeper=no_sleep, retain_from=retain_from)

    monkeypatch.setattr(order_source, "windowed", fake)
    stale = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)
    retained = LISTED + "    retain_from: 2026-01-01\n"
    updated = definitions(monkeypatch, tmp_path, retained).resolve_job_def(JOB_NAME)
    with pytest.raises(dg.Failure, match="retention settings changed"):
        _ = stale.execute_in_process(partition_key="2026-10-01")
    with pytest.raises(dg.Failure, match="trim is still pending"):
        _ = updated.execute_in_process(partition_key="2026-10-01")

    pipeline = windowed_pipeline("shopify_orders", write_settings(tmp_path))
    trim = Trim("shopify_orders", date(2026, 1, 1), ZoneInfo("UTC"))
    counts = preview_trim(pipeline, trim, ORDERS)
    _ = apply_trim(pipeline, trim, ORDERS, ConfirmedTrim(counts, "confirmed"))
    assert updated.execute_in_process(partition_key="2026-10-01").success
    assert rows(tmp_path, "select order_id from {s}.orders") == [
        ("gid://shopify/Order/2",)
    ]

    lower = Trim(trim.source, date(2025, 12, 31), trim.zone)
    with pytest.raises(ValueError, match="already applied cutoff"):
        _ = preview_trim(pipeline, lower, ORDERS)
    with pytest.raises(ValueError, match="already applied cutoff"):
        _ = apply_trim(pipeline, lower, ORDERS, ConfirmedTrim({}, "lower"))
    removed_floor = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)
    with pytest.raises(dg.Failure, match="already applied cutoff"):
        _ = removed_floor.execute_in_process(partition_key="2026-10-01")
