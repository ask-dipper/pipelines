with source as (
    select * from {{ source('meta_ads_objects', 'ads') }}
),

-- Every id Meta lists now. Meta stops listing an object it deletes, so one
-- read before the listing began and not in it was deleted.
listed as (
    select id from {{ source('meta_ads_objects', 'ad_ids') }}
),

listing as (
    select max(listed_at) as listed_at
    from {{ source('meta_ads_objects', 'ad_ids') }}
),

deleted as (
    select source.id
    from source
    cross join listing
    left join listed on source.id = listed.id
    where listed.id is null and source.updated_time < listing.listed_at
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
