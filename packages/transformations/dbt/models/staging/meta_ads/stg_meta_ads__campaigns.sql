with source as (
    select * from {{ source('meta_ads', 'campaigns') }}
)

select
    source.id as campaign_id,
    source.account_id,
    source.name as campaign_name,
    source.objective,
    source.status,
    source.effective_status,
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
