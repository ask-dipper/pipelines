with source as (
    select * from {{ source('shopify_subscriptions', 'subscriptions') }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    cast(active_subscriptions as bigint) as active_subscriptions,
    cast(subscriptions_added as bigint) as subscriptions_added,
    cast(subscriptions_canceled as bigint) as subscriptions_canceled
from source
