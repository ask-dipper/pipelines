"""TikTok Ads audience reports, creative library, identities and Spark Ads
posts, against the offline fake of v1.3 in ``test_tiktok_ads``."""

from datetime import date
from pathlib import Path
from typing import cast

import pytest

from analytics_ingestion.tiktok_ads.source import load_tiktok_ads
from tests.test_tiktok_ads import (
    NOW,
    Row,
    TikTok,
    ad_row,
    endpoint,
    environment,
    names,
    query,
    rows,
)


def test_audience_reports_split_each_ad_day_by_their_dimension(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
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

    tiktok = TikTok(report=by_audience)
    report = load_tiktok_ads(
        environment(monkeypatch, tmp_path), session=tiktok, now=NOW
    )

    audience = {
        tuple(names(query(r)["dimensions"])): query(r)
        for r in tiktok.requests
        if endpoint(r) == "report/integrated/get/"
    }
    assert set(audience) == {
        ("ad_id", "stat_time_day"),
        ("ad_id", "stat_time_day", "age", "gender"),
        ("ad_id", "stat_time_day", "platform"),
        ("ad_id", "stat_time_day", "placement"),
    }
    for dimensions, params in audience.items():
        assert params["report_type"] == (
            "BASIC" if len(dimensions) == 2 else "AUDIENCE"
        )
        assert params["data_level"] == "AUCTION_AD"
        assert {"video_watched_2s", "video_views_p25", "average_video_play"} <= set(
            names(params["metrics"])
        )
    # Every report in a run reads the same days.
    assert (
        tiktok.report_ranges()
        == tiktok.report_ranges("age")
        == tiktok.report_ranges("platform")
        == tiktok.report_ranges("placement")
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
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    tiktok = TikTok(
        entities={
            "ad/get/": [
                [
                    {
                        "ad_id": "111",
                        "video_id": "v1",
                        "image_ids": ["i1", "i2"],
                        "identity_type": "AUTH_CODE",
                        "tiktok_item_id": "7300",
                    }
                ]
            ],
            "file/video/ad/search/": [
                [{"video_id": "v1", "duration": 15.2, "displayable": True}]
            ],
            "file/image/ad/search/": [[{"image_id": "i1", "width": 720}]],
            "identity/get/": [[{"identity_id": "id1", "identity_type": "AUTH_CODE"}]],
            "tt_video/list/": [
                [
                    {
                        "item_info": {"item_id": "7300", "text": "Cozy"},
                        "user_info": {"identity_id": "id1", "tiktok_name": "fixture"},
                        "auth_info": {"ad_auth_status": "AUTHORIZED"},
                        "video_info": {"duration": 9.5},
                    }
                ]
            ],
        }
    )

    report = load_tiktok_ads(
        environment(monkeypatch, tmp_path), session=tiktok, now=NOW
    )

    sizes = {endpoint(r): query(r)["page_size"] for r in tiktok.requests}
    assert sizes["file/video/ad/search/"] == "100"
    assert sizes["file/image/ad/search/"] == "100"
    assert sizes["identity/get/"] == "100"
    assert sizes["tt_video/list/"] == "50"
    assert {k: report[f"{k}_rows"] for k in ("videos", "images", "identities")} == {
        "videos": 1,
        "images": 1,
        "identities": 1,
    }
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
