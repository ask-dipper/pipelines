with source as (
    select * from {{ source(
        'shopify_store_credit_summaries', 'store_credit_summaries'
    ) }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    currency_code,
    starting_store_credit_balance as starting_balance_amount,
    ending_store_credit_balance as ending_balance_amount,
    store_credit_balance_net_change as net_change_amount
from source
