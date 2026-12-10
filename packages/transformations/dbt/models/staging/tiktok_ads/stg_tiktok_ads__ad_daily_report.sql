with source as (
    select * from {{ source('tiktok_ads', 'ad_daily_report') }}
)

select
    source.advertiser_id,
    source.ad_id,
    cast(cast(source.stat_time_day as timestamp) as date) as report_date,
    cast(source.spend as decimal(38, 9)) as spend_amount,
    cast(source.impressions as bigint) as impressions,
    cast(source.clicks as bigint) as clicks,
    cast(source.reach as bigint) as reach,
    cast(source.conversion as bigint) as conversions,
    cast(source.complete_payment as bigint) as complete_payments,
    cast(source.video_play_actions as bigint) as video_plays,
    cast(source.video_watched_2s as bigint) as video_views_2s,
    cast(source.video_watched_6s as bigint) as video_views_6s,
    cast(source.video_views_p25 as bigint) as video_views_p25,
    cast(source.video_views_p50 as bigint) as video_views_p50,
    cast(source.video_views_p75 as bigint) as video_views_p75,
    cast(source.video_views_p100 as bigint) as video_views_p100,
    cast(source.average_video_play as decimal(38, 9)) as average_play_seconds,
    cast(source.average_video_play_per_user as decimal(38, 9))
        as average_play_seconds_per_user,
    cast(source.likes as bigint) as ad_likes,
    cast(source.comments as bigint) as ad_comments,
    cast(source.shares as bigint) as ad_shares,
    cast(source.follows as bigint) as ad_follows,
    cast(source.profile_visits as bigint) as profile_visits
from source
