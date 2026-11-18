"""What the Meta Ads source asks for and keeps: the statuses that include
archived and deleted objects, each table's fields with their raw types and
descriptions, and each table's description."""

from dlt.common.data_types.typing import TDataType

from analytics_ingestion.meta_ads.actions import ACTION_LISTS

CAMPAIGN_STATUSES = [
    "ACTIVE",
    "PAUSED",
    "DELETED",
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
}
INSIGHT: Fields = {
    "ad_id": ("text", "Ad the row measures; merge key with date_start."),
    "date_start": ("date", "Day measured, in the ad account's time zone; merge key."),
    "date_stop": ("date", "Last day measured; equals date_start for daily rows."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad."),
    "adset_id": ("text", "Ad set that holds the ad."),
    "account_currency": ("text", "ISO currency code of the money values."),
    "spend": ("decimal", "Amount spent, in the account currency."),
    "impressions": ("bigint", "Times the ad was on screen."),
    "reach": ("bigint", "People who saw the ad at least once that day."),
    "frequency": ("decimal", "Average impressions per person reached."),
    "clicks": ("bigint", "All clicks on the ad."),
    "unique_clicks": ("bigint", "People who clicked the ad."),
    "inline_link_clicks": ("bigint", "Clicks on links that lead to destinations."),
    "ctr": ("decimal", "Clicks divided by impressions, as a percentage."),
    "cpc": ("decimal", "Spend per click, in the account currency."),
    "cpm": ("decimal", "Spend per 1,000 impressions, in the account currency."),
    "cpp": ("decimal", "Spend per 1,000 people reached, in the account currency."),
}
OBJECTS = {
    # Each table maps to (edge, fields, statuses, description).
    "campaigns": (
        "campaigns",
        CAMPAIGN,
        CAMPAIGN_STATUSES,
        "Every campaign, merged on id.",
    ),
    "ad_sets": ("adsets", AD_SET, AD_SET_STATUSES, "Every ad set, merged on id."),
    "ads": ("ads", AD, AD_STATUSES, "Every ad, merged on id."),
    "ad_creatives": ("adcreatives", CREATIVE, None, "Every ad creative, merged on id."),
}
DESCRIPTIONS = {
    "ad_accounts": "The ad account, merged on id.",
    **{table: spec[3] for table, spec in OBJECTS.items()},
    "ad_insights": "Daily ad-level delivery and spend, merged on ad_id and date_start.",
    **{f"ad_insights__{name}": text_ for name, text_ in ACTION_LISTS.items()},
}
