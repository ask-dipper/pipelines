with source as (
    select * from {{ source('tiktok_ads', 'ad_groups') }}
)

select
    source.adgroup_id as ad_group_id,
    source.campaign_id,
    source.advertiser_id,
    source.adgroup_name as ad_group_name,
    source.placement_type,
    source.optimization_goal,
    source.billing_event,
    source.bid_type,
    cast(source.bid_price as decimal(38, 9)) as bid_amount,
    source.budget_mode,
    cast(source.budget as decimal(38, 9)) as budget_amount,
    source.schedule_type,
    {{ utc_timestamp_from_text('source.schedule_start_time') }}
        as schedule_start_at,
    {{ utc_timestamp_from_text('source.schedule_end_time') }}
        as schedule_end_at,
    source.operation_status,
    source.secondary_status,
    {{ utc_timestamp_from_text('source.create_time') }} as created_at,
    {{ utc_timestamp_from_text('source.modify_time') }} as updated_at
from source
