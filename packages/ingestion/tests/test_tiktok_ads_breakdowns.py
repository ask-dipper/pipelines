"""TikTok Ads hourly and audience reports, creative library, identities and
Spark Ads posts, against the offline fake of v1.3 in ``test_tiktok_ads``."""

from datetime import date
from pathlib import Path
from typing import cast

from tests.conftest import ThrottledAdapter
from tests.source_environment import write_settings
from tests.test_tiktok_ads import (
    Row,
    TikTok,
    ad_row,
    daily,
    endpoint,
    names,
    query,
    read,
    rows,
)


def test_the_hourly_report_reads_each_day_of_the_window_on_its_own(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    def hourly(start: date, end: date) -> list[Row]:
        assert start == end  # TikTok reads hourly reports one day at a time.
        row = ad_row("111", start)
        return [
            {
                "dimensions": {"ad_id": "111", "stat_time_hour": f"{start} {hour}"},
                "metrics": cast(dict[str, object], row["metrics"]),
            }
            for hour in ("09:00:00", "10:00:00")
        ]

    tiktok = TikTok(report=hourly).install(throttled_adapter)

    report = read(write_settings(tmp_path), tables=["ad_hourly_report"])

    # [13 Nov, 21 Nov) touches eight days: one request each.
    assert tiktok.report_ranges("ad_hourly_report") == [
        (f"2026-11-{day}", f"2026-11-{day}") for day in range(13, 21)
    ]
    assert report["ad_hourly_report_rows"] == 16
    [first, *_] = tiktok.requests
    assert query(first)["report_type"] == "BASIC"
    assert "video_watched_2s" in names(query(first)["metrics"])
    assert rows(
        tmp_path,
        "select ad_id, stat_time_hour, spend from raw_tiktok_ads.ad_hourly_report "
        "order by stat_time_hour limit 2",
    ) == [
        ("111", "2026-11-13 09:00:00", "1.50"),
        ("111", "2026-11-13 10:00:00", "1.50"),
    ]


def test_audience_reports_split_each_ad_day_by_their_dimension(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    def by_audience(start: date, _end: date) -> list[Row]:
        row = ad_row("111", start)
        dimensions = cast(dict[str, object], row["dimensions"])
        metrics = cast(dict[str, object], row["metrics"])
        return [
            {
                "dimensions": {**dimensions, "age": age, "gender": "FEMALE"},
                "metrics": {**metrics, "video_watched_2s": watched},
            }
            for age, watched in (("AGE_18_24", "30"), ("AGE_25_34", "12"))
        ]

    tiktok = TikTok(report=by_audience).install(throttled_adapter)
    audience = [
        "ad_age_gender_daily_report",
        "ad_platform_daily_report",
        "ad_placement_daily_report",
    ]

    report = read(write_settings(tmp_path), tables=audience)

    for table in audience:
        assert tiktok.report_ranges(table) == [("2026-11-13", "2026-11-20")]
    for request in tiktok.requests:
        params = query(request)
        assert params["report_type"] == "AUDIENCE"
        assert params["data_level"] == "AUCTION_AD"
        assert {"video_watched_2s", "video_views_p25", "average_video_play"} <= set(
            names(params["metrics"])
        )
    assert report["ad_age_gender_daily_report_rows"] == 2
    assert rows(
        tmp_path,
        "select ad_id, stat_time_day, age, gender, video_watched_2s "
        "from raw_tiktok_ads.ad_age_gender_daily_report order by age",
    ) == [
        ("111", "2026-11-13 00:00:00", "AGE_18_24", "FEMALE", "30"),
        ("111", "2026-11-13 00:00:00", "AGE_25_34", "FEMALE", "12"),
    ]
    assert rows(
        tmp_path, "select platform from raw_tiktok_ads.ad_platform_daily_report"
    ) == [("NONE",)]


def test_reads_the_creative_library_identities_and_spark_posts(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    ad: Row = {
        "ad_id": "111",
        "video_id": "v1",
        "image_ids": ["i1", "i2"],
        "identity_type": "AUTH_CODE",
        "tiktok_item_id": "7300",
    }
    post: Row = {
        "item_info": {"item_id": "7300", "text": "Cozy"},
        "user_info": {"identity_id": "id1", "tiktok_name": "fixture"},
        "auth_info": {"ad_auth_status": "AUTHORIZED"},
        "video_info": {"duration": 9.5},
    }
    video: Row = {"video_id": "v1", "duration": 15.2, "displayable": True}
    image: Row = {"image_id": "i1", "width": 720}
    identity: Row = {"identity_id": "id1", "identity_type": "AUTH_CODE"}
    tiktok = TikTok(
        entities={
            "ad/get/": [[ad]],
            "file/video/ad/search/": [[video]],
            "file/image/ad/search/": [[image]],
            "identity/get/": [[identity]],
            "tt_video/list/": [[post]],
        },
        report=daily("111"),
    ).install(throttled_adapter)
    tables = ["ads", "videos", "images", "identities", "spark_ad_posts"]

    report = read(write_settings(tmp_path), tables=tables)

    sizes = {endpoint(r): query(r)["page_size"] for r in tiktok.requests}
    assert sizes == {
        "ad/get/": "1000",
        "file/video/ad/search/": "100",
        "file/image/ad/search/": "100",
        "identity/get/": "100",
        "tt_video/list/": "50",
    }
    assert {name: report[f"{name}_rows"] for name in tables} == dict.fromkeys(tables, 1)
    assert rows(
        tmp_path, "select video_id, duration, displayable from raw_tiktok_ads.videos"
    ) == [("v1", "15.2", "True")]
    assert rows(
        tmp_path,
        "select item_id, post_text, identity_id, tiktok_name, ad_auth_status, "
        "duration from raw_tiktok_ads.spark_ad_posts",
    ) == [("7300", "Cozy", "id1", "fixture", "AUTHORIZED", "9.5")]
    assert rows(
        tmp_path,
        "select ads.ad_id, ads.tiktok_item_id, images.value "
        "from raw_tiktok_ads.ads__image_ids as images "
        "join raw_tiktok_ads.ads on images._dlt_parent_id = ads._dlt_id "
        "order by images._dlt_list_idx",
    ) == [("111", "7300", "i1"), ("111", "7300", "i2")]
