with source as (
    select * from {{ source('google_ads', 'campaigns') }}
)

select
    source.customer_id,
    source.campaign_id,
    source.campaign_name,
    source.status,
    source.serving_status,
    source.primary_status,
    source.advertising_channel_type,
    source.advertising_channel_sub_type,
    source.bidding_strategy_type,
    source.start_date_time,
    source.end_date_time,
    {{ micros_amount('source.budget_amount_micros') }} as budget_amount
from source
