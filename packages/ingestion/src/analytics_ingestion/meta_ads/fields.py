"""What the Meta Ads source asks for and keeps: the statuses that include
archived objects, each table's fields with their raw types and
descriptions, and each table's description."""

from dlt.common.data_types.typing import TDataType

from analytics_ingestion.meta_ads.actions import ACTION_LISTS

# Meta rejects DELETED as a status filter (code 100, subcode 1815001), so
# deleted objects are not listed: an object that ``LISTED`` no longer holds
# was deleted.
CAMPAIGN_STATUSES = [
    "ACTIVE",
    "PAUSED",
    "ARCHIVED",
    "IN_PROCESS",
    "WITH_ISSUES",
]
AD_SET_STATUSES = [*CAMPAIGN_STATUSES, "CAMPAIGN_PAUSED"]
AD_STATUSES = [
    *AD_SET_STATUSES,
    "ADSET_PAUSED",
    "PENDING_REVIEW",
    "DISAPPROVED",
    "PREAPPROVED",
    "PENDING_BILLING_INFO",
]

Fields = dict[str, tuple[TDataType, str]]

ACCOUNT: Fields = {
    "id": ("text", "Ad account identity with the act_ prefix; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Ad account name at extraction."),
    "currency": ("text", "ISO currency code of every money value in this account."),
    "timezone_name": ("text", "Time zone that insights dates are reported in."),
    "timezone_offset_hours_utc": (
        "decimal",
        "Offset of that time zone from UTC, in hours.",
    ),
    "account_status": ("bigint", "Meta's account status code; 1 is active."),
    "disable_reason": ("bigint", "Meta's reason code when the account is disabled."),
    "created_time": ("timestamp", "When the ad account was created."),
}
BUDGETS: Fields = {
    "daily_budget": (
        "bigint",
        "Daily budget in the currency's minor units, such as cents.",
    ),
    "lifetime_budget": ("bigint", "Lifetime budget in the currency's minor units."),
    "budget_remaining": ("bigint", "Budget left in the currency's minor units."),
}
CAMPAIGN: Fields = {
    "id": ("text", "Campaign identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Campaign name at extraction."),
    "objective": ("text", "Campaign objective, such as OUTCOME_SALES."),
    "status": (
        "text",
        "Status the advertiser set: ACTIVE, PAUSED, DELETED or ARCHIVED.",
    ),
    "effective_status": ("text", "Delivery status after parent and review states."),
    "buying_type": ("text", "Buying type, such as AUCTION."),
    "bid_strategy": ("text", "Bid strategy for campaign budgets."),
    **BUDGETS,
    "spend_cap": ("bigint", "Spend limit in the currency's minor units."),
    "special_ad_categories": ("json", "Special ad categories the campaign declares."),
    "start_time": ("timestamp", "When the campaign starts delivering."),
    "stop_time": ("timestamp", "When the campaign stops delivering."),
    "created_time": ("timestamp", "When the campaign was created."),
    "updated_time": ("timestamp", "When the campaign last changed."),
}
AD_SET: Fields = {
    "id": ("text", "Ad set identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad set."),
    "name": ("text", "Ad set name at extraction."),
    "status": (
        "text",
        "Status the advertiser set: ACTIVE, PAUSED, DELETED or ARCHIVED.",
    ),
    "effective_status": ("text", "Delivery status after parent and review states."),
    "optimization_goal": (
        "text",
        "What delivery optimizes for, such as OFFSITE_CONVERSIONS.",
    ),
    "billing_event": ("text", "What the advertiser pays for, such as IMPRESSIONS."),
    "bid_strategy": ("text", "Bid strategy for the ad set."),
    "bid_amount": ("bigint", "Bid cap in the currency's minor units."),
    **BUDGETS,
    "destination_type": ("text", "Where the ad sends people, such as WEBSITE."),
    "promoted_object": ("json", "The pixel, event or object the ad set promotes."),
    "attribution_spec": ("json", "Attribution windows the ad set optimizes for."),
    "targeting": ("json", "Audience targeting specification."),
    "start_time": ("timestamp", "When the ad set starts delivering."),
    "end_time": ("timestamp", "When the ad set stops delivering."),
    "created_time": ("timestamp", "When the ad set was created."),
    "updated_time": ("timestamp", "When the ad set last changed."),
}
AD: Fields = {
    "id": ("text", "Ad identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad."),
    "adset_id": ("text", "Ad set that holds the ad."),
    "creative_id": ("text", "Ad creative the ad shows."),
    "name": ("text", "Ad name at extraction."),
    "status": (
        "text",
        "Status the advertiser set: ACTIVE, PAUSED, DELETED or ARCHIVED.",
    ),
    "effective_status": ("text", "Delivery status after parent and review states."),
    "tracking_specs": ("json", "Pixels and events that track the ad's conversions."),
    "created_time": ("timestamp", "When the ad was created."),
    "updated_time": ("timestamp", "When the ad last changed."),
}
CREATIVE: Fields = {
    "id": ("text", "Ad creative identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Ad creative name at extraction."),
    "status": ("text", "Creative status, such as ACTIVE or DELETED."),
    "object_type": ("text", "Kind of creative, such as SHARE or VIDEO."),
    "title": ("text", "Headline text."),
    "body": ("text", "Primary text."),
    "call_to_action_type": ("text", "Call-to-action button, such as SHOP_NOW."),
    "link_url": ("text", "Destination link."),
    "url_tags": ("text", "Query string Meta appends to the destination link."),
    "effective_object_story_id": ("text", "Page post that the creative publishes."),
    "object_story_spec": ("json", "Page post specification: link, media and text."),
    "asset_feed_spec": ("json", "Dynamic creative assets: texts, images and links."),
    "image_hash": ("text", "Library image the creative shows; matches ad_images.hash."),
    "image_url": ("text", "Link to the creative's image; Meta may expire it."),
    "video_id": ("text", "Library video the creative shows; matches ad_videos.id."),
    "thumbnail_url": (
        "text",
        "Link to a thumbnail of the creative; Meta may expire it.",
    ),
}
IMAGE: Fields = {
    "id": ("text", "Image identity, the account number and hash; merge key."),
    "hash": ("text", "Image hash that creatives use to name the image."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Image file name at upload."),
    "status": ("text", "Image status, such as ACTIVE or DELETED."),
    "width": ("bigint", "Width in pixels as Meta serves it."),
    "height": ("bigint", "Height in pixels as Meta serves it."),
    "original_width": ("bigint", "Width in pixels as uploaded."),
    "original_height": ("bigint", "Height in pixels as uploaded."),
    "permalink_url": ("text", "Lasting link to the image."),
    "url": ("text", "Link to the image file; Meta may expire it."),
    "created_time": ("timestamp", "When the image was uploaded."),
    "updated_time": ("timestamp", "When the image last changed."),
}
VIDEO_ASSET: Fields = {
    "id": ("text", "Video identity; merge key."),
    "title": ("text", "Video title."),
    "description": ("text", "Video description."),
    "length": ("decimal", "Video length in seconds."),
    "permalink_url": ("text", "Path of the video on Facebook, after facebook.com."),
    "picture": ("text", "Link to a thumbnail of the video; Meta may expire it."),
    "created_time": ("timestamp", "When the video was uploaded."),
    "updated_time": ("timestamp", "When the video last changed."),
}
INSIGHT_KEYS: Fields = {
    "ad_id": ("text", "Ad the row measures; merge key with date_start."),
    "date_start": ("date", "Day measured, in the ad account's time zone; merge key."),
    "date_stop": ("date", "Last day measured; equals date_start for daily rows."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad."),
    "adset_id": ("text", "Ad set that holds the ad."),
    "account_currency": ("text", "ISO currency code of the money values."),
}
DELIVERY: Fields = {
    "spend": ("decimal", "Amount spent, in the account currency."),
    "impressions": ("bigint", "Times the ad was on screen."),
    "clicks": ("bigint", "All clicks on the ad."),
    "inline_link_clicks": ("bigint", "Clicks on links that lead to destinations."),
}
# Meta reports each as a list of action stats; the loader keeps the
# video_view entry. Meta does not report them with an hourly breakdown.
VIDEO: Fields = {
    "video_play_actions": (
        "bigint",
        "Times the video started playing, replays included.",
    ),
    "video_thruplay_watched_actions": (
        "bigint",
        "ThruPlays: plays to the end, or of at least 15 seconds.",
    ),
    "video_p25_watched_actions": ("bigint", "Plays that reached 25% of the video."),
    "video_p50_watched_actions": ("bigint", "Plays that reached 50% of the video."),
    "video_p75_watched_actions": ("bigint", "Plays that reached 75% of the video."),
    "video_p95_watched_actions": ("bigint", "Plays that reached 95% of the video."),
    "video_p100_watched_actions": ("bigint", "Plays that reached the video's end."),
    "video_30_sec_watched_actions": (
        "bigint",
        "Plays of at least 30 seconds, or to the end of a shorter video.",
    ),
    "video_avg_time_watched_actions": (
        "decimal",
        "Average seconds watched per play.",
    ),
}
INSIGHT: Fields = {
    **INSIGHT_KEYS,
    "spend": DELIVERY["spend"],
    "impressions": DELIVERY["impressions"],
    "reach": ("bigint", "People who saw the ad at least once that day."),
    "frequency": ("decimal", "Average impressions per person reached."),
    "clicks": DELIVERY["clicks"],
    "unique_clicks": ("bigint", "People who clicked the ad."),
    "inline_link_clicks": DELIVERY["inline_link_clicks"],
    "ctr": ("decimal", "Clicks divided by impressions, as a percentage."),
    "cpc": ("decimal", "Spend per click, in the account currency."),
    "cpm": ("decimal", "Spend per 1,000 impressions, in the account currency."),
    "cpp": ("decimal", "Spend per 1,000 people reached, in the account currency."),
    **VIDEO,
}
BREAKDOWN_FIELDS: Fields = {
    "age": ("text", "Age range of the people reached, such as 25-34; merge key."),
    "gender": (
        "text",
        "Gender of the people reached: female, male or unknown; merge key.",
    ),
    "publisher_platform": (
        "text",
        "Where the ad ran, such as facebook or instagram; merge key.",
    ),
    "platform_position": (
        "text",
        "Placement on that platform, such as feed or instagram_reels; merge key.",
    ),
    "device_platform": (
        "text",
        "Device the ad was seen on: mobile_app, mobile_web or desktop; merge key.",
    ),
    "hourly_stats_aggregated_by_advertiser_time_zone": (
        "text",
        "Hour measured in account time, as 13:00:00 - 13:59:59; merge key.",
    ),
}
# Each breakdown table maps to (breakdowns, carries actions and video,
# description). Meta allows these breakdowns only on their own.
BREAKDOWNS: dict[str, tuple[tuple[str, ...], bool, str]] = {
    "ad_insights_age_gender": (
        ("age", "gender"),
        True,
        "Daily ad delivery by age and gender, merged on the keys and both.",
    ),
    "ad_insights_placement": (
        ("publisher_platform", "platform_position"),
        True,
        "Daily ad delivery by platform and placement, merged on the keys and both.",
    ),
    "ad_insights_device": (
        ("device_platform",),
        True,
        "Daily ad delivery by device platform, merged on the keys and device.",
    ),
    # Meta returns neither conversions nor video metrics by hour.
    "ad_insights_hourly": (
        ("hourly_stats_aggregated_by_advertiser_time_zone",),
        False,
        "Hourly ad delivery, merged on ad_id, date_start and the hour.",
    ),
}
BREAKDOWN_ACTIONS = {"actions", "action_values"}
BREAKDOWN_TABLES: tuple[str, ...] = tuple(
    table for table, (_, rich, _) in BREAKDOWNS.items() if rich
)
HOURLY_TABLES: tuple[str, ...] = tuple(
    table for table, (_, rich, _) in BREAKDOWNS.items() if not rich
)


def breakdown_fields(table: str) -> Fields:
    """Columns of one ``BREAKDOWNS`` table, keys first."""
    names, rich, _ = BREAKDOWNS[table]
    return {
        **INSIGHT_KEYS,
        **{name: BREAKDOWN_FIELDS[name] for name in names},
        **DELIVERY,
        **(VIDEO if rich else {}),
    }


# Tables read from an ad account edge by update time: (edge, fields,
# statuses, description).
OBJECTS = {
    "campaigns": (
        "campaigns",
        CAMPAIGN,
        CAMPAIGN_STATUSES,
        "Campaigns changed in a window, merged on id.",
    ),
    "ad_sets": (
        "adsets",
        AD_SET,
        AD_SET_STATUSES,
        "Ad sets changed in a window, merged on id.",
    ),
    "ads": ("ads", AD, AD_STATUSES, "Ads changed in a window, merged on id."),
}
# Tables read by id through the table before them: (parent, fields,
# description).
ASSETS = {
    "ad_creatives": (
        "ads",
        CREATIVE,
        "Creatives of the ads changed in a window, merged on id.",
    ),
    "ad_images": (
        "ad_creatives",
        IMAGE,
        "Library images those creatives show, merged on id.",
    ),
    "ad_videos": (
        "ad_creatives",
        VIDEO_ASSET,
        "Library videos those creatives show, merged on id.",
    ),
}
# Every id of an ``OBJECTS`` table that Meta lists now, replaced on every
# read: the table, its objects' table and singular name.
LISTED = {
    "campaign_ids": ("campaigns", "campaign"),
    "ad_set_ids": ("ad_sets", "ad set"),
    "ad_ids": ("ads", "ad"),
}


# When each ``LISTED`` table's latest listing began, merged on the table: a
# listing that finds nothing leaves its table empty and still records here.
LISTINGS = "listings"
LISTING: Fields = {
    "listed_table": ("text", "The ids table the listing replaced, such as ad_ids."),
    "listed_at": (
        "timestamp",
        (
            "Start of its latest listing; an object read before it and not "
            "listed was deleted."
        ),
    ),
}
LISTINGS_DESCRIPTION = (
    "When each ids table's latest listing began, one row per table, "
    "so a listing that finds nothing still counts."
)


def listed_fields(name: str) -> Fields:
    return {
        "id": ("text", f"Identity of a {name} Meta lists now."),
        "listed_at": (
            "timestamp",
            f"Listing start; a {name} read before it and not listed was deleted.",
        ),
    }


DESCRIPTIONS = {
    "ad_accounts": "The ad account, replaced on every read.",
    **{table: spec[3] for table, spec in OBJECTS.items()},
    **{
        table: (
            f"Every {name} id Meta lists now, archived ones included; "
            "replaced on every read."
        )
        for table, (_, name) in LISTED.items()
    },
    **{table: spec[2] for table, spec in ASSETS.items()},
    "ad_insights": "Daily ad-level delivery and spend, merged on ad_id and date_start.",
    **{f"ad_insights__{name}": text_ for name, text_ in ACTION_LISTS.items()},
    **{table: spec[2] for table, spec in BREAKDOWNS.items()},
    **{
        f"{table}__{name}": ACTION_LISTS[name]
        for table, (_, rich, _) in BREAKDOWNS.items()
        if rich
        for name in sorted(BREAKDOWN_ACTIONS)
    },
}

OBJECTS_SOURCE = "meta_ads_objects"
INSIGHTS_SOURCE = "meta_ads_insights"
BREAKDOWNS_SOURCE = "meta_ads_breakdowns"
HOURLY_SOURCE = "meta_ads_hourly"

SOURCE_TABLES: dict[str, tuple[str, ...]] = {
    OBJECTS_SOURCE: ("ad_accounts", *OBJECTS, *LISTED, *ASSETS),
    INSIGHTS_SOURCE: ("ad_insights",),
    BREAKDOWNS_SOURCE: BREAKDOWN_TABLES,
    HOURLY_SOURCE: HOURLY_TABLES,
}
