with source as (
    select * from {{ source('shopify_costs', 'costs') }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    sale_id,
    cost as cost_amount,
    currency_code
from source
