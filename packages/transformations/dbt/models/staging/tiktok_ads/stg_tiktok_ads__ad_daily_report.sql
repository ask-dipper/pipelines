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
    cast(source.video_views_p100 as bigint) as video_views_p100,
    cast(source.likes as bigint) as ad_likes,
    cast(source.comments as bigint) as ad_comments,
    cast(source.shares as bigint) as ad_shares
from source
