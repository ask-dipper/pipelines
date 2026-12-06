with source as (
    select * from {{ source('tiktok_ads', 'campaigns') }}
)

select
    source.campaign_id,
    source.advertiser_id,
    source.campaign_name,
    source.objective_type,
    source.budget_mode,
    cast(source.budget as decimal(38, 9)) as budget_amount,
    source.operation_status,
    source.secondary_status,
    {{ utc_timestamp_from_text('source.create_time') }} as created_at,
    {{ utc_timestamp_from_text('source.modify_time') }} as updated_at
from source
