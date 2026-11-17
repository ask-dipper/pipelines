with source as (
    select * from {{ source('shopify_sessions', 'sessions') }}
)

select
    shop_id,
    day,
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
    ) as sessions_that_completed_checkout,
    _run_id as source_run_id,
    {{ utc_timestamp('_observed_at') }} as source_observed_at,
    _api_version as source_api_version,
    cast(_extraction_revision as bigint) as source_extraction_revision
from source
