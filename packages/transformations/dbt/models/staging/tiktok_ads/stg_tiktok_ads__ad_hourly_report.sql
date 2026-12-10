with source as (
    select * from {{ source('tiktok_ads', 'ad_hourly_report') }}
),

hours as (
    select
        source.*,
        cast(source.stat_time_hour as timestamp) as hour_start
    from source
)

select
    hours.advertiser_id,
    hours.ad_id,
    cast(hours.hour_start as date) as report_date,
    cast(extract(hour from hours.hour_start) as bigint) as report_hour,
    cast(hours.spend as decimal(38, 9)) as spend_amount,
    cast(hours.impressions as bigint) as impressions,
    cast(hours.clicks as bigint) as clicks,
    cast(hours.reach as bigint) as reach,
    cast(hours.conversion as bigint) as conversions,
    cast(hours.complete_payment as bigint) as complete_payments,
    cast(hours.video_play_actions as bigint) as video_plays,
    cast(hours.video_watched_2s as bigint) as video_views_2s,
    cast(hours.video_watched_6s as bigint) as video_views_6s,
    cast(hours.video_views_p25 as bigint) as video_views_p25,
    cast(hours.video_views_p50 as bigint) as video_views_p50,
    cast(hours.video_views_p75 as bigint) as video_views_p75,
    cast(hours.video_views_p100 as bigint) as video_views_p100,
    cast(hours.average_video_play as decimal(38, 9)) as average_play_seconds
from hours
