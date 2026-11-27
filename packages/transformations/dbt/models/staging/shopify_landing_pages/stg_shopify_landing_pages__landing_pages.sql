with source as (
    select * from {{ source('shopify_landing_pages', 'landing_pages') }}
)

select
    shop_id,
    day,
    shop_time_zone,
    {{ utc_timestamp('day_start') }} as day_started_at,
    {{ utc_timestamp('day_end') }} as day_ended_at,
    is_day_closed,
    landing_page_type,
    landing_page_path,
    is_bot,
    cast(sessions as bigint) as sessions,
    cast(bounces as bigint) as bounces,
    cast(pageviews as bigint) as pageviews,
    cast(
        sessions_with_cart_additions as bigint
    ) as sessions_with_cart_additions,
    cast(
        sessions_that_completed_checkout as bigint
    ) as sessions_that_completed_checkout
from source
