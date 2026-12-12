"""Network reporting must not change the daily ad report's grain."""

from datetime import date
from pathlib import Path

import pytest

from analytics_ingestion.google_ads import source
from tests.conftest import ThrottledAdapter
from tests.source_environment import write_settings
from tests.test_google_ads import GoogleAds, Row, fake_credentials, metrics, read, rows


def test_one_ad_serves_on_two_networks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, throttled_adapter: ThrottledAdapter
) -> None:
    monkeypatch.setattr(source, "service_account_credentials", fake_credentials)

    def report(resource: str, start: date, _end: date) -> list[Row]:
        assert resource == "ad_group_ad"
        return [
            {
                "segments": {"date": start.isoformat(), "adNetworkType": network},
                "adGroup": {"id": "11"},
                "adGroupAd": {"ad": {"id": "111"}},
                "metrics": metrics(cost),
            }
            for network, cost in (("SEARCH", "10"), ("CONTENT", "20"))
        ]

    google = GoogleAds(report=report).install(throttled_adapter)
    _ = read(write_settings(tmp_path), tables=("ad_network_daily",))
    assert google.windows("ad_group_ad") == [("2026-11-01", "2026-11-03")]
    assert all("segments.ad_network_type" in query for query in google.queries())
    assert rows(
        tmp_path,
        "select ad_network_type, cost_micros from raw_google_ads.ad_network_daily "
        "order by 1",
    ) == [("CONTENT", "20"), ("SEARCH", "10")]
