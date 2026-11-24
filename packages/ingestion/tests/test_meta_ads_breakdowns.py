"""Meta Ads breakdowns, hourly delivery, video metrics and the creative
library, against the offline fake of the Graph API in ``test_meta_ads``."""

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast

from tests.test_meta_ads import TODAY, decoded, fixture, load, rows


def test_each_breakdown_is_its_own_request_and_table(tmp_path: Path) -> None:
    meta = fixture()
    _ = load(tmp_path, meta)

    asked = {q["breakdowns"][0]: q for q in meta.query("insights") if "breakdowns" in q}
    assert set(asked) == {
        "age,gender",
        "publisher_platform,platform_position",
        "device_platform",
        "hourly_stats_aggregated_by_advertiser_time_zone",
    }
    for split, query in asked.items():
        # Meta rejects breakdown names as fields; it returns them unasked.
        assert not set(split.split(",")) & set(query["fields"][0].split(","))
    placement = asked["publisher_platform,platform_position"]["fields"][0].split(",")
    assert {"actions", "action_values", "video_p25_watched_actions"} <= set(placement)
    assert "reach" not in placement
    hourly = asked["hourly_stats_aggregated_by_advertiser_time_zone"]
    assert "actions" not in hourly["fields"][0].split(",")
    assert "video_p25_watched_actions" not in hourly["fields"][0]
    assert "action_attribution_windows" not in hourly
    assert rows(
        tmp_path,
        "select ad_id, date_start, age, gender, spend, video_p25_watched_actions "
        "from raw_meta_ads.ad_insights_age_gender order by 1, 2",
    ) == [
        ("101", date(2026, 10, 30), "25-34", "female", Decimal("12.34"), 40),
        ("101", date(2026, 10, 31), "25-34", "female", Decimal("12.34"), 40),
        ("102", date(2026, 10, 30), "25-34", "female", Decimal("0.5"), 40),
    ]
    assert rows(
        tmp_path,
        "select a.action_type, a.value from "
        "raw_meta_ads.ad_insights_placement__action_values a "
        "join raw_meta_ads.ad_insights_placement i on a._dlt_parent_id = i._dlt_id "
        "where i.ad_id = '101' and i.date_start = '2026-10-30'",
    ) == [("purchase", Decimal("150.5"))]
    assert rows(
        tmp_path,
        "select hourly_stats_aggregated_by_advertiser_time_zone, impressions "
        "from raw_meta_ads.ad_insights_hourly where ad_id = '102'",
    ) == [("13:00:00 - 13:59:59", 1000)]


def test_video_metrics_keep_the_video_view_figure(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture())
    assert rows(
        tmp_path,
        "select video_p25_watched_actions, video_thruplay_watched_actions, "
        "video_avg_time_watched_actions, video_p100_watched_actions "
        "from raw_meta_ads.ad_insights where ad_id = '102'",
    ) == [(40, 12, Decimal("4.5"), None)]


def test_hourly_skips_days_older_than_meta_keeps(tmp_path: Path) -> None:
    old = fixture()
    _ = load(tmp_path, old, history=date(2020, 1, 1))
    assert not [q for q in old.query("insights") if "hourly" in str(q)]
    meta = fixture()
    recent = tmp_path / "recent"
    recent.mkdir()
    _ = load(recent, meta, history=TODAY - timedelta(days=400))
    [hourly] = [
        q for q in meta.query("insights") if "hourly" in q.get("breakdowns", [""])[0]
    ]
    since = cast(dict[str, str], decoded(hourly["time_range"][0]))["since"]
    assert since == (TODAY - timedelta(days=390)).isoformat()


def test_creatives_join_to_the_image_and_video_library(tmp_path: Path) -> None:
    meta = fixture()
    report = load(tmp_path, meta)
    assert (report["ad_images_rows"], report["ad_videos_rows"]) == (1, 1)
    # Meta answers a 500-row page of creatives with HTTP 500.
    assert meta.query("adcreatives")[0]["limit"] == ["50"]
    assert meta.query("advideos")[0]["limit"] == ["50"]
    assert rows(
        tmp_path,
        "select c.id, i.name, v.title, v.length from raw_meta_ads.ad_creatives c "
        "join raw_meta_ads.ad_images i on i.hash = c.image_hash "
        "join raw_meta_ads.ad_videos v on v.id = c.video_id",
    ) == [("c1", "blanket.jpg", "Blanket reel", Decimal("15.2"))]
