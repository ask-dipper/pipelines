"""A run of a daily report source reads recent days, or exactly the days it
is asked for. A request never moves where recent runs got to, and never
claims the source is covered."""

from collections.abc import Mapping
from datetime import date
from pathlib import Path
from typing import cast

import pytest

from analytics_ingestion.ga4.source import load_ga4
from analytics_ingestion.google_ads.source import load_google_ads
from analytics_ingestion.kit.dagster import Metadata, Windowed
from analytics_ingestion.kit.window import DayRequest
from analytics_ingestion.meta_ads.source import load_meta_ads
from analytics_ingestion.tiktok_ads.source import MAX_DAYS, load_tiktok_ads
from tests import test_ga4 as ga4
from tests import test_google_ads as google
from tests import test_meta_ads as meta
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
    assert (report["window_start"], report["window_end"]) == (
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


def ga4_days(api: ga4.Ga4) -> list[str]:
    """The distinct days the run asked GA4 for, oldest first."""
    ranges = [cast(list[dict[str, str]], body["dateRanges"])[0] for body in api.bodies]
    return sorted({found["startDate"] for found in ranges} - {"yesterday"})


def test_ga4_reads_the_days_asked_for_and_keeps_its_place(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = ga4.environment(tmp_path, monkeypatch)
    raw = tmp_path / "state/ga4/local/ga4.duckdb"
    _ = load_ga4(env, api=ga4.Ga4(), now=ga4.NOW)
    covered = coverage(raw)

    asked = ga4.Ga4()
    week = DayRequest(date(2026, 9, 1), date(2026, 9, 7))
    report = load_ga4(env, week, api=asked, now=ga4.NOW)

    assert ga4_days(asked) == ga4.iso(date(2026, 9, 1), date(2026, 9, 7))
    assert (report["window_start"], report["window_end"]) == (
        "2026-09-01",
        "2026-09-07",
    )
    assert coverage(raw) == covered
    # The next recent run rereads from where the first one got to, and still
    # never before the history start the request reached behind.
    recent = ga4.Ga4()
    _ = load_ga4(env, api=recent, now=ga4.NOW)
    assert ga4_days(recent) == ga4.iso(date(2026, 11, 1), ga4.YESTERDAY)


def test_meta_ads_reads_the_days_asked_for_and_keeps_its_place(tmp_path: Path) -> None:
    env = meta.environment(tmp_path)
    raw = tmp_path / "state/meta_ads/local/meta_ads.duckdb"
    _ = load_meta_ads(env, session=meta.Meta(), now=meta.NOW)
    covered = coverage(raw)

    asked = meta.Meta()
    report = load_meta_ads(env, SEPTEMBER, session=asked, now=meta.NOW)

    # Every insights request, each breakdown included, reads the same days.
    assert {insights["time_range"][0] for insights in asked.query("insights")} == {
        '{"since": "2026-09-01", "until": "2026-09-30"}'
    }
    assert (report["window_start"], report["window_end"]) == (
        "2026-09-01",
        "2026-09-30",
    )
    assert coverage(raw) == covered
    # The next recent run rereads the 28 days before where the first one got to.
    recent = meta.Meta()
    report = load_meta_ads(env, session=recent, now=meta.NOW)
    assert (report["window_start"], report["window_end"]) == (
        "2026-10-04",
        "2026-11-01",
    )


def test_a_stretch_of_over_a_year_loads_in_pieces(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The job cuts the stretch by the source's largest piece; each piece is
    its own load, and TikTok still asks for 30 days at a time within it."""
    env = tiktok.environment(monkeypatch, tmp_path)
    api = tiktok.TikTok(report=tiktok.daily("111"))

    def load(run_env: Mapping[str, str], request: DayRequest | None) -> Metadata:
        return load_tiktok_ads(run_env, request, session=api, now=tiktok.NOW)

    stretch = DayRequest(date(2025, 10, 1), date(2026, 11, 20))
    report = Windowed(load, largest=MAX_DAYS).run(env, stretch)

    days = (date(2026, 11, 20) - date(2025, 10, 1)).days + 1
    assert report["pieces"] == 3
    assert len(cast(list[str], report["load_ids"])) == 3
    ranges = api.report_ranges()
    assert (ranges[0][0], ranges[-1][1]) == ("2025-10-01", "2026-11-20")
    assert tiktok.rows(
        tmp_path,
        "select count(*), count(distinct stat_time_day) "
        "from raw_tiktok_ads.ad_daily_report",
    ) == [(days, days)]
    # Nothing was claimed: a requested stretch publishes no coverage.
    assert coverage(tmp_path / "state/tiktok_ads/local/tiktok_ads.duckdb") == {}
