with source as (
    select * from {{ source(
        'shopify_store_credit_transactions', 'store_credit_transactions'
    ) }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    store_credit_id as transaction_id,
    {{ utc_timestamp('occurred_at') }} as occurred_at,
    store_credit_event as event_type,
    store_credit_source as made_by,
    currency_code,
    {{ utc_timestamp('store_credit_expires_at') }} as expires_at,
    customer_id,
    order_id,
    company_id,
    company_location_id,
    credited_store_credit_value as credited_amount,
    debited_store_credit_value as debited_amount,
    expired_store_credit_value as expired_amount
from source
