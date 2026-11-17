with source as (
    select * from {{ source('google_ads', 'ad_groups') }}
)

select
    source.customer_id,
    source.ad_group_id,
    source.campaign_id,
    source.ad_group_name,
    source.status,
    source.type as ad_group_type,
    {{ micros_amount('source.cpc_bid_micros') }} as cpc_bid_amount
from source
