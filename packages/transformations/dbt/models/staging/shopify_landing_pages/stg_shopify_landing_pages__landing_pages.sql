with source as (
    select * from {{ source('shopify_landing_pages', 'landing_pages') }}
),

days as (
    select *
    from {{ source('shopify_landing_pages', 'landing_pages_report_days') }}
)

select
    source.shop_id,
    source.day,
    {{ utc_timestamp('days.window_start') }} as day_started_at,
    source.landing_page_type,
    source.landing_page_path,
    source.is_bot,
    cast(source.sessions as bigint) as sessions,
    cast(source.bounces as bigint) as bounces,
    cast(source.pageviews as bigint) as pageviews,
    cast(
        source.sessions_with_cart_additions as bigint
    ) as sessions_with_cart_additions,
    cast(
        source.sessions_that_completed_checkout as bigint
    ) as sessions_that_completed_checkout,
    source._run_id as source_run_id,
    {{ utc_timestamp('source._observed_at') }} as source_observed_at,
    source._api_version as source_api_version,
    cast(source._extraction_revision as bigint) as source_extraction_revision
from source
left join days
    on
        source.shop_id = days.shop_id
        and source.day = days.day
