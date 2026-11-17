with source as (
    select * from {{ source('meta_ads', 'ad_insights') }}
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
    source.cpp as cpp_amount
from source
