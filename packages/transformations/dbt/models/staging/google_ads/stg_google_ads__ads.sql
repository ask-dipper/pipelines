with source as (
    select * from {{ source('google_ads', 'ads') }}
)

select
    source.customer_id,
    source.ad_group_id,
    source.ad_id,
    source.campaign_id,
    source.ad_name,
    source.ad_type,
    source.status,
    source.approval_status,
    source.final_urls
from source
