"""Meta Ads breakdowns, hourly delivery, video metrics and the creative
library, against the offline fake of the Graph API in ``test_meta_ads``."""

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfo

import pytest

from analytics_ingestion.kit.windowed import complete_day_end
from analytics_ingestion.meta_ads.fields import (
    BREAKDOWNS_SOURCE,
    HOURLY_SOURCE,
    INSIGHTS_SOURCE,
    OBJECTS_SOURCE,
)
from tests.meta_fakes import freeze_meta_clock
from tests.test_meta_ads import END, ad, decoded, fixture, load, rows


def test_each_breakdown_is_its_own_request_and_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    freeze_meta_clock(monkeypatch, END)
    meta = fixture()
    _ = load(tmp_path, meta, source_name=BREAKDOWNS_SOURCE)
    _ = load(tmp_path, meta, source_name=HOURLY_SOURCE)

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
        "from raw_meta_ads_breakdowns.ad_insights_age_gender order by 1, 2",
        source_name=BREAKDOWNS_SOURCE,
    ) == [
        ("101", date(2026, 10, 30), "25-34", "female", Decimal("12.34"), 40),
        ("101", date(2026, 10, 31), "25-34", "female", Decimal("12.34"), 40),
        ("102", date(2026, 10, 30), "25-34", "female", Decimal("0.5"), 40),
    ]
    assert rows(
        tmp_path,
        "select a.action_type, a.value from "
        "raw_meta_ads_breakdowns.ad_insights_placement__action_values a "
        "join raw_meta_ads_breakdowns.ad_insights_placement i "
        "on a._dlt_parent_id = i._dlt_id "
        "where i.ad_id = '101' and i.date_start = '2026-10-30'",
        source_name=BREAKDOWNS_SOURCE,
    ) == [("purchase", Decimal("150.5"))]
    assert rows(
        tmp_path,
        "select hourly_stats_aggregated_by_advertiser_time_zone, impressions "
        "from raw_meta_ads_hourly.ad_insights_hourly where ad_id = '102'",
        source_name=HOURLY_SOURCE,
    ) == [("13:00:00 - 13:59:59", 1000)]


def test_video_metrics_keep_the_video_view_figure(tmp_path: Path) -> None:
    _ = load(tmp_path, fixture(), source_name=INSIGHTS_SOURCE)
    assert rows(
        tmp_path,
        "select video_p25_watched_actions, video_thruplay_watched_actions, "
        "video_avg_time_watched_actions, video_p100_watched_actions "
        "from raw_meta_ads_insights.ad_insights where ad_id = '102'",
        source_name=INSIGHTS_SOURCE,
    ) == [(40, 12, Decimal("4.5"), None)]


def test_hourly_rejects_windows_older_than_meta_keeps(tmp_path: Path) -> None:
    today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    old = fixture()
    with pytest.raises(ValueError, match="390 days"):
        _ = load(
            tmp_path,
            old,
            (today - timedelta(days=500), today - timedelta(days=400)),
            source_name=HOURLY_SOURCE,
        )
    assert not old.query("insights")

    spanning = fixture()
    with pytest.raises(ValueError, match="390 days"):
        _ = load(
            tmp_path,
            spanning,
            (today - timedelta(days=400), today),
            source_name=HOURLY_SOURCE,
        )
    assert not spanning.query("insights")

    recent = fixture()
    recent_start = today - timedelta(days=388)
    _ = load(
        tmp_path,
        recent,
        (recent_start, today - timedelta(days=387)),
        source_name=HOURLY_SOURCE,
    )
    [hourly, *_] = [
        q for q in recent.query("insights") if "hourly" in q.get("breakdowns", [""])[0]
    ]
    since = cast(dict[str, str], decoded(hourly["time_range"][0]))["since"]
    assert (
        since
        == recent_start.astimezone(ZoneInfo("America/Los_Angeles")).date().isoformat()
    )

    account_today = datetime.now(ZoneInfo("America/Los_Angeles")).date()
    cutoff = account_today - timedelta(days=390)
    ny_midnight = datetime(
        cutoff.year, cutoff.month, cutoff.day, tzinfo=ZoneInfo("America/New_York")
    )
    shifted = fixture()
    with pytest.raises(ValueError) as exc_info:
        _ = load(
            tmp_path,
            shifted,
            (ny_midnight, ny_midnight + timedelta(days=1)),
            source_name=HOURLY_SOURCE,
        )
    assert "America/Los_Angeles" in str(exc_info.value)
    assert "reporting_time_zone" in str(exc_info.value)
    assert "390 days" in str(exc_info.value)
    assert not shifted.query("insights")


def test_creatives_join_to_the_image_and_video_library(tmp_path: Path) -> None:
    meta = fixture()
    report = load(tmp_path, meta, source_name=OBJECTS_SOURCE)
    assert (report["ad_creatives_rows"], report["ad_images_rows"]) == (1, 1)
    assert report["ad_videos_rows"] == 1
    # Creatives are looked up directly by node id (v26+ deprecated ?ids=),
    # while library images and videos are batch-filtered on the ad account edges.
    assert meta.lookups() == ["c1"]
    [images] = meta.query("adimages")
    assert decoded(images["hashes"][0]) == ["abc"]
    [videos] = meta.query("advideos")
    assert decoded(videos["filtering"][0]) == [
        {"field": "id", "operator": "IN", "value": ["v1"]}
    ]
    assert rows(
        tmp_path,
        "select c.id, i.name, v.title, v.length "
        "from raw_meta_ads_objects.ad_creatives c "
        "join raw_meta_ads_objects.ad_images i on i.hash = c.image_hash "
        "join raw_meta_ads_objects.ad_videos v on v.id = c.video_id",
        source_name=OBJECTS_SOURCE,
    ) == [("c1", "blanket.jpg", "Blanket reel", Decimal("15.2"))]


def test_lookups_skip_what_meta_will_not_show(tmp_path: Path) -> None:
    meta = fixture()
    meta.page_size = 100
    meta.edges["ads"] = [
        *(ad(str(n), creative=f"c{n}") for n in range(1, 61)),
        ad("61", creative="c_gone"),
    ]
    meta.objects |= {f"c{n}": {"id": f"c{n}"} for n in range(2, 61)}
    meta.objects["c20"] = {"id": "c20", "video_id": "non_library"}

    report = load(tmp_path, meta, source_name=OBJECTS_SOURCE)

    assert report["ad_creatives_rows"] == 60
    assert report["ad_videos_rows"] == 1
    # Unreadable creative id (code 100, subcode 33) is skipped while others load;
    # non-library video ids are omitted by advideos without direct node lookups.
    assert "c_gone" in meta.lookups()
    assert "non_library" not in meta.lookups()
    assert len(meta.lookups()) == 61


def test_complete_account_day_end_caps_at_account_midnight() -> None:
    la = "America/Los_Angeles"
    assert complete_day_end(
        date(2026, 1, 8),
        date(2026, 1, 10),
        la,
        datetime(2026, 1, 10, 10, tzinfo=UTC),
    ) == datetime(2026, 1, 10, 8, tzinfo=UTC)
    assert complete_day_end(
        date(2026, 1, 8),
        date(2026, 1, 9),
        la,
        datetime(2026, 1, 10, 8, tzinfo=UTC),
    ) == datetime(2026, 1, 10, 8, tzinfo=UTC)
    assert (
        complete_day_end(
            date(2026, 1, 10),
            date(2026, 1, 10),
            la,
            datetime(2026, 1, 10, 10, tzinfo=UTC),
        )
        is None
    )
    assert complete_day_end(
        date(2026, 1, 1),
        date(2026, 1, 11),
        "Asia/Tokyo",
        datetime(2026, 1, 10, 16, tzinfo=UTC),
    ) == datetime(2026, 1, 10, 15, tzinfo=UTC)


def test_hourly_retention_cutoff_uses_account_local_date(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    freeze_meta_clock(monkeypatch, datetime(2026, 12, 2, 2, tzinfo=UTC))
    ok = fixture()
    _ = load(
        tmp_path,
        ok,
        (datetime(2025, 11, 6, 8, tzinfo=UTC), datetime(2025, 11, 7, 8, tzinfo=UTC)),
        source_name=HOURLY_SOURCE,
    )
    [hourly] = [
        q for q in ok.query("insights") if "hourly" in q.get("breakdowns", [""])[0]
    ]
    since = cast(dict[str, str], decoded(hourly["time_range"][0]))["since"]
    assert since == "2025-11-06"

    too_old = fixture()
    with pytest.raises(ValueError) as exc_info:
        _ = load(
            tmp_path,
            too_old,
            (
                datetime(2025, 11, 5, 8, tzinfo=UTC),
                datetime(2025, 11, 6, 8, tzinfo=UTC),
            ),
            source_name=HOURLY_SOURCE,
        )
    assert "2025-11-06" in str(exc_info.value)
    assert "America/Los_Angeles" in str(exc_info.value)
