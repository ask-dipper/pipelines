"""Regression test for Google Ads shopping_product_daily without product_item_id."""

from datetime import date
from pathlib import Path

import pytest

from analytics_ingestion.google_ads import source
from tests.conftest import ThrottledAdapter
from tests.source_environment import write_settings
from tests.test_google_ads import GoogleAds, Row, fake_credentials, metrics, read, rows


def test_shopping_product_daily_row_without_product_item_id_loads_empty_key(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    throttled_adapter: ThrottledAdapter,
) -> None:
    monkeypatch.setattr(source, "service_account_credentials", fake_credentials)
    env = write_settings(tmp_path)

    def unattributed_product(resource: str, start: date, _end: date) -> list[Row]:
        if resource != "shopping_performance_view":
            return []
        return [
            {
                "campaign": {"id": "1"},
                "segments": {"date": start.isoformat(), "productItemId": "sku-1"},
                "metrics": metrics("1000000"),
            },
            {
                "campaign": {"id": "1"},
                "segments": {"date": start.isoformat()},
                "metrics": metrics("500000"),
            },
        ]

    _ = GoogleAds(report=unattributed_product).install(throttled_adapter)

    report = read(env, tables=("shopping_product_daily",))

    assert report["shopping_product_daily_rows"] == 2
    assert rows(
        tmp_path,
        "select product_item_id, cost_micros "
        "from raw_google_ads.shopping_product_daily order by product_item_id",
    ) == [("", "500000"), ("sku-1", "1000000")]
