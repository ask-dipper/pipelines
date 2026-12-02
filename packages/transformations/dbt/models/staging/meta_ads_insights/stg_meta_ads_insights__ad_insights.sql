with source as (
    select * from {{ source('meta_ads_insights', 'ad_insights') }}
)

select
    source.ad_id,
    source.date_start as report_date,
    source.account_id,
    source.campaign_id,
    source.adset_id as ad_set_id,
    source.account_currency,
    source.spend as spend_amount,
    source.impressions,
    source.reach,
    source.frequency,
    source.clicks,
    source.unique_clicks,
    source.inline_link_clicks,
    source.ctr,
    source.cpc as cpc_amount,
    source.cpm as cpm_amount,
    source.cpp as cpp_amount,
    source.video_play_actions as video_plays,
    source.video_thruplay_watched_actions as video_thruplays,
    source.video_p25_watched_actions as video_p25_watched,
    source.video_p50_watched_actions as video_p50_watched,
    source.video_p75_watched_actions as video_p75_watched,
    source.video_p95_watched_actions as video_p95_watched,
    source.video_p100_watched_actions as video_p100_watched,
    source.video_30_sec_watched_actions as video_30s_watched,
    source.video_avg_time_watched_actions as video_avg_watch_seconds
from source
