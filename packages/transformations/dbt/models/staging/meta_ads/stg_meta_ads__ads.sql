with source as (
    select * from {{ source('meta_ads', 'ads') }}
)

select
    source.id as ad_id,
    source.account_id,
    source.campaign_id,
    source.adset_id as ad_set_id,
    source.creative_id as ad_creative_id,
    source.name as ad_name,
    source.status,
    source.effective_status,
    source.tracking_specs,
    {{ utc_timestamp('source.created_time') }} as created_at,
    {{ utc_timestamp('source.updated_time') }} as updated_at
from source
