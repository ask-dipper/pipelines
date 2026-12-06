with source as (
    select * from {{ source('meta_ads_objects', 'ads') }}
),

deleted as (
    {{ meta_ads_deleted_ids('source', 'ad_ids') }}
)

select
    source.id as ad_id,
    source.account_id,
    source.campaign_id,
    source.adset_id as ad_set_id,
    source.creative_id as ad_creative_id,
    source.name as ad_name,
    case
        when deleted.id is not null then 'DELETED' else source.status
    end as status,
    case
        when deleted.id is not null then 'DELETED' else source.effective_status
    end as effective_status,
    source.tracking_specs,
    {{ utc_timestamp('source.created_time') }} as created_at,
    {{ utc_timestamp('source.updated_time') }} as updated_at
from source
left join deleted on source.id = deleted.id
