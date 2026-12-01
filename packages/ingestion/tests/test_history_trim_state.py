"""Stale or pending Dagster definitions may not write trimmed data back."""

from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import pytest

from analytics_ingestion.defs import shopify_orders
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify.history_trim import (
    ConfirmedTrim,
    Trim,
    apply_trim,
    preview_trim,
)
from analytics_ingestion.shopify.order_source import windowed
from tests.no_sleep import no_sleep
from tests.shopify_fakes import SHOP, FakeShop, order
from tests.source_environment import write_settings
from tests.test_order_dagster import JOB_NAME, LISTED, definitions
from tests.test_order_source import rows, run


def test_a_queued_load_checks_the_committed_cutoff_and_receipt(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    shop.add(order(2, created="2026-01-01T00:00:00Z"))
    _ = run(tmp_path, shop)

    def fake(*, retain_from: datetime | None = None) -> WindowedSource:
        return windowed(transport=shop, sleeper=no_sleep, retain_from=retain_from)

    monkeypatch.setattr(shopify_orders, "windowed", fake)
    stale = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)
    retained = LISTED + "    retain_from: 2026-01-01\n"
    updated = definitions(monkeypatch, tmp_path, retained).resolve_job_def(JOB_NAME)
    with pytest.raises(dg.Failure, match="retention settings changed"):
        _ = stale.execute_in_process(partition_key="2026-10-01")
    with pytest.raises(dg.Failure, match="trim is still pending"):
        _ = updated.execute_in_process(partition_key="2026-10-01")

    pipeline = windowed().pipeline(write_settings(tmp_path))
    trim = Trim("shopify_orders", date(2026, 1, 1), ZoneInfo("UTC"))
    ids = [(SHOP, "gid://shopify/Order/2")]
    counts = preview_trim(pipeline, trim, ids)
    _ = apply_trim(pipeline, trim, ConfirmedTrim(counts, "confirmed"), ids)
    assert updated.execute_in_process(partition_key="2026-10-01").success
    assert rows(tmp_path, "select order_id from {s}.orders") == [
        ("gid://shopify/Order/2",)
    ]

    lower = Trim(trim.source, date(2025, 12, 31), trim.zone)
    with pytest.raises(ValueError, match="already applied cutoff"):
        _ = preview_trim(pipeline, lower, ids)
    with pytest.raises(ValueError, match="already applied cutoff"):
        _ = apply_trim(pipeline, lower, ConfirmedTrim({}, "lower"), ids)
    removed_floor = definitions(monkeypatch, tmp_path).resolve_job_def(JOB_NAME)
    with pytest.raises(dg.Failure, match="already applied cutoff"):
        _ = removed_floor.execute_in_process(partition_key="2026-10-01")
