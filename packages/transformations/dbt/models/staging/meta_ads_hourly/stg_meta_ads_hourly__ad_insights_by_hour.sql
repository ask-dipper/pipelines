with source as (
    select * from {{ source('meta_ads_hourly', 'ad_insights_hourly') }}
)

select
    source.ad_id,
    source.date_start as report_date,
    -- Meta names the hour as a range, such as 13:00:00 - 13:59:59.
    cast(
        substring(source.hourly_stats_aggregated_by_advertiser_time_zone, 1, 2)
        as bigint
    ) as report_hour,
    source.account_id,
    source.campaign_id,
    source.adset_id as ad_set_id,
    source.account_currency,
    source.spend as spend_amount,
    source.impressions,
    source.clicks,
    source.inline_link_clicks
from source
