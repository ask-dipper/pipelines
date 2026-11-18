"""A run of a daily report source reads recent days, or exactly the days it
is asked for. A request never moves where recent runs got to, and never
claims the source is covered."""

from datetime import date
from pathlib import Path

import pytest

from analytics_ingestion.google_ads.source import load_google_ads
from analytics_ingestion.kit.window import DayRequest
from analytics_ingestion.tiktok_ads.source import load_tiktok_ads
from tests import test_google_ads as google
from tests import test_tiktok_ads as tiktok
from tests.duckdb_reads import coverage

SEPTEMBER = DayRequest(date(2026, 9, 1), date(2026, 9, 30))


def test_tiktok_reads_the_days_asked_for_and_keeps_its_place(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = tiktok.environment(monkeypatch, tmp_path)
    raw = tmp_path / "state/tiktok_ads/local/tiktok_ads.duckdb"
    _ = load_tiktok_ads(env, session=tiktok.TikTok(), now=tiktok.NOW)
    covered = coverage(raw)

    asked = tiktok.TikTok(report=tiktok.daily("111"))
    report = load_tiktok_ads(env, SEPTEMBER, session=asked, now=tiktok.NOW)

    assert asked.report_ranges() == [("2026-09-01", "2026-09-30")]
    assert (report["report_start"], report["report_end"]) == (
        "2026-09-01",
        "2026-09-30",
    )
    assert report["ad_daily_report_rows"] == 30
    assert coverage(raw) == covered
    # The next recent run rereads from where the first one got to.
    recent = tiktok.TikTok()
    _ = load_tiktok_ads(env, session=recent, now=tiktok.NOW)
    assert recent.report_ranges() == [("2026-11-13", "2026-11-20")]


def test_google_ads_reads_the_days_asked_for_and_keeps_its_place(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = google.environment(monkeypatch, tmp_path)
    raw = tmp_path / "state/google_ads/local/google_ads.duckdb"

    def load(session: google.GoogleAds, request: DayRequest | None = None) -> None:
        _ = load_google_ads(env, request, session=session, now=google.NOW)

    load(google.GoogleAds())
    covered = coverage(raw)

    asked = google.GoogleAds(report=google.daily("1"))
    load(asked, SEPTEMBER)

    # Every report reads the same days.
    assert asked.windows("campaign") == [("2026-09-01", "2026-09-30")]
    assert asked.windows("keyword_view") == [("2026-09-01", "2026-09-30")]
    assert google.rows(
        tmp_path,
        "select count(*), min(date), max(date) from raw_google_ads.campaign_daily",
    ) == [(30, "2026-09-01", "2026-09-30")]
    assert coverage(raw) == covered
    # The next recent run rereads from where the first one got to.
    recent = google.GoogleAds()
    load(recent)
    assert recent.windows("campaign") == [("2026-10-21", "2026-11-20")]
