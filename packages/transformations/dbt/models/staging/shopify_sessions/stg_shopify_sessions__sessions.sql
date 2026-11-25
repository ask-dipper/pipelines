with source as (
    select * from {{ source('shopify_sessions', 'sessions') }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    {{ utc_timestamp('hour') }} as hour_started_at,
    device_type,
    country_code,
    traffic_type,
    marketing_channel,
    is_bot,
    cast(sessions as bigint) as sessions,
    cast(
        sessions_with_cart_additions as bigint
    ) as sessions_with_cart_additions,
    cast(
        sessions_that_reached_checkout as bigint
    ) as sessions_that_reached_checkout,
    cast(
        sessions_that_completed_checkout as bigint
    ) as sessions_that_completed_checkout
from source
