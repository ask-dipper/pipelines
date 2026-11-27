"""The TikTok Ads ad-level reports, by day or by hour, and the fields each
keeps, all as source text."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date

from analytics_ingestion.tiktok_ads.listings import Fields, pick

# The ad reports include deleted ads only when asked.
ALL_ADS = json.dumps(
    [{"field_name": "ad_status", "filter_type": "IN", "filter_value": '["STATUS_ALL"]'}]
)


@dataclass(frozen=True)
class Report:
    """One ``report/integrated/get/`` report by ad and advertiser day or hour,
    merged on its dimensions and windowed on the second, its time. A request
    spans at most ``chunk_days`` days, TikTok's limit for that time."""

    report_type: str
    dimensions: Fields
    metrics: Fields
    description: str
    chunk_days: int = 30

    @property
    def key(self) -> tuple[str, ...]:
        return tuple(self.dimensions)

    @property
    def window_field(self) -> str:
        return self.key[1]

    def params(self, start: date, end: date) -> dict[str, object]:
        """The query for the inclusive days ``start`` to ``end``."""
        return {
            "report_type": self.report_type,
            "data_level": "AUCTION_AD",
            "dimensions": json.dumps(list(self.dimensions)),
            "metrics": json.dumps(list(self.metrics)),
            "filtering": ALL_ADS,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
        }

    def row(self, advertiser: str, found: Mapping[str, object]) -> dict[str, object]:
        """One response row, its dimensions and metrics flattened."""
        return {
            "advertiser_id": advertiser,
            **{name: pick(found, ("dimensions", name)) for name in self.dimensions},
            **{name: pick(found, ("metrics", name)) for name in self.metrics},
        }

    @property
    def fields(self) -> dict[str, str]:
        return {
            "advertiser_id": "Advertiser account the report was read for.",
            **self.dimensions,
            **self.metrics,
        }


AD_DAY: Fields = {
    "ad_id": "Ad the metrics belong to; part of the merge key.",
    "stat_time_day": (
        "Day text in the advertiser account's time zone; part of the merge key."
    ),
}
VIDEO_METRICS: Fields = {
    "video_play_actions": "Video plays, as source text.",
    "video_watched_2s": "Plays of at least 2 seconds, as source text.",
    "video_watched_6s": "Plays of at least 6 seconds, as source text.",
    "video_views_p25": "Plays to at least 25% of the video, as source text.",
    "video_views_p50": "Plays to at least 50% of the video, as source text.",
    "video_views_p75": "Plays to at least 75% of the video, as source text.",
    "video_views_p100": "Video plays to completion, as source text.",
    "average_video_play": "Average seconds watched per play, as source text.",
}
DELIVERY_METRICS: Fields = {
    "spend": "Amount spent in the account currency, as source text.",
    "impressions": "Times the ad was shown, as source text.",
    "clicks": "Destination clicks, as source text.",
    "reach": (
        "Unique users who saw the ad in the row's day or hour, as source text; "
        "not additive across days, hours or breakdown values."
    ),
    "conversion": "Conversions for the ad group's optimization event, as source text.",
}
AUDIENCE = (
    "TikTok audience report by ad, advertiser day and {}, deleted ads "
    "included, merged on the dimensions."
)
REPORTS: dict[str, Report] = {
    "ad_daily_report": Report(
        report_type="BASIC",
        dimensions=AD_DAY,
        metrics={
            **DELIVERY_METRICS,
            "complete_payment": "Purchase events attributed to the ad, as source text.",
            **VIDEO_METRICS,
            "average_video_play_per_user": (
                "Average seconds watched per user, as source text."
            ),
            "likes": "Likes on the ad, as source text.",
            "comments": "Comments on the ad, as source text.",
            "shares": "Shares of the ad, as source text.",
            "follows": "Follows of the posting account from the ad, as source text.",
            "profile_visits": "Profile visits from the ad, as source text.",
        },
        description=(
            "TikTok basic ad report by advertiser day, deleted ads included, "
            "merged on ad_id and stat_time_day."
        ),
    ),
    "ad_hourly_report": Report(
        report_type="BASIC",
        dimensions={
            "ad_id": "Ad the metrics belong to; part of the merge key.",
            "stat_time_hour": (
                "Start of the hour, as text in the advertiser account's time "
                "zone; part of the merge key."
            ),
        },
        metrics={
            **DELIVERY_METRICS,
            "complete_payment": "Purchase events attributed to the ad, as source text.",
            **VIDEO_METRICS,
        },
        description=(
            "TikTok basic ad report by advertiser hour, deleted ads included, "
            "merged on ad_id and stat_time_hour."
        ),
        # TikTok reads hourly reports one day at a time.
        chunk_days=1,
    ),
    "ad_age_gender_daily_report": Report(
        report_type="AUDIENCE",
        dimensions={
            **AD_DAY,
            "age": "Age band, such as AGE_25_34; part of the merge key.",
            "gender": "Gender: MALE, FEMALE or NONE; part of the merge key.",
        },
        metrics={**DELIVERY_METRICS, **VIDEO_METRICS},
        description=AUDIENCE.format("age band and gender"),
    ),
    "ad_platform_daily_report": Report(
        report_type="AUDIENCE",
        dimensions={
            **AD_DAY,
            "platform": (
                "Device platform, such as IOS or ANDROID; part of the merge key."
            ),
        },
        metrics={**DELIVERY_METRICS, **VIDEO_METRICS},
        description=AUDIENCE.format("device platform"),
    ),
    "ad_placement_daily_report": Report(
        report_type="AUDIENCE",
        dimensions={
            **AD_DAY,
            "placement": (
                "Placement, such as PLACEMENT_TIKTOK or PLACEMENT_PANGLE; part of "
                "the merge key."
            ),
        },
        metrics={**DELIVERY_METRICS, **VIDEO_METRICS},
        description=AUDIENCE.format("placement"),
    ),
}
