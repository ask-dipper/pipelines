with source as (
    select * from {{ source('meta_ads_objects', 'campaigns') }}
),

-- Every id Meta lists now. Meta stops listing an object it deletes, so one
-- read before the listing began and not in it was deleted.
listed as (
    select id from {{ source('meta_ads_objects', 'campaign_ids') }}
),

listing as (
    select max(listed_at) as listed_at
    from {{ source('meta_ads_objects', 'campaign_ids') }}
),

deleted as (
    select source.id
    from source
    cross join listing
    left join listed on source.id = listed.id
    where listed.id is null and source.updated_time < listing.listed_at
)

select
    source.id as campaign_id,
    source.account_id,
    source.name as campaign_name,
    source.objective,
    case
        when deleted.id is not null then 'DELETED' else source.status
    end as status,
    case
        when deleted.id is not null then 'DELETED' else source.effective_status
    end as effective_status,
    source.buying_type,
    source.bid_strategy,
    source.daily_budget as daily_budget_minor_units,
    source.lifetime_budget as lifetime_budget_minor_units,
    source.budget_remaining as budget_remaining_minor_units,
    source.spend_cap as spend_cap_minor_units,
    source.special_ad_categories,
    {{ utc_timestamp('source.start_time') }} as start_at,
    {{ utc_timestamp('source.stop_time') }} as end_at,
    {{ utc_timestamp('source.created_time') }} as created_at,
    {{ utc_timestamp('source.updated_time') }} as updated_at
from source
left join deleted on source.id = deleted.id
