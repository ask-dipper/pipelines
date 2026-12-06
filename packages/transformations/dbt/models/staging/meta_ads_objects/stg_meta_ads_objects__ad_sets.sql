with source as (
    select * from {{ source('meta_ads_objects', 'ad_sets') }}
),

deleted as (
    {{ meta_ads_deleted_ids('source', 'ad_set_ids') }}
)

select
    source.id as ad_set_id,
    source.account_id,
    source.campaign_id,
    source.name as ad_set_name,
    case
        when deleted.id is not null then 'DELETED' else source.status
    end as status,
    case
        when deleted.id is not null then 'DELETED' else source.effective_status
    end as effective_status,
    source.optimization_goal,
    source.billing_event,
    source.bid_strategy,
    source.bid_amount as bid_minor_units,
    source.daily_budget as daily_budget_minor_units,
    source.lifetime_budget as lifetime_budget_minor_units,
    source.budget_remaining as budget_remaining_minor_units,
    source.destination_type,
    source.promoted_object,
    source.attribution_spec,
    source.targeting,
    {{ utc_timestamp('source.start_time') }} as start_at,
    {{ utc_timestamp('source.end_time') }} as end_at,
    {{ utc_timestamp('source.created_time') }} as created_at,
    {{ utc_timestamp('source.updated_time') }} as updated_at
from source
left join deleted on source.id = deleted.id
